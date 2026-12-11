"""Bronze to silver transformations for orders.

Rows are cleaned and typed, the latest version of each order is kept, and rows
that cannot be used are returned separately with a ``reason``. Quarantined rows
keep the original bronze values.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from pyspark.sql.window import Window

from config.settings import BRONZE_TABLES

PROMO_SCHEMA = StructType(
    [
        StructField("code", StringType(), True),
        StructField("pct", IntegerType(), True),
    ]
)

MISSING_ORDER_ID = "missing_order_id"
MISSING_CUSTOMER_ID = "missing_customer_id"
INVALID_ORDER_TS = "invalid_order_ts"

RAW_COLUMN = "_raw"


def business_columns(df: DataFrame) -> list[str]:
    """Source columns, without the ingestion metadata."""
    return [name for name in df.columns if not name.startswith("_")]


def drop_exact_duplicates(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(business_columns(df))


def clean_orders(df: DataFrame) -> DataFrame:
    """Type and trim the columns and parse ``promo_json``. ``promo_json`` is kept."""
    return (
        df.withColumn(RAW_COLUMN, F.struct(*[F.col(name) for name in df.columns]))
        .withColumn("order_id", F.col("order_id").try_cast("int"))
        .withColumn("customer_id", F.col("customer_id").try_cast("int"))
        .withColumn("status", F.trim(F.lower(F.col("status"))))
        .withColumn("channel", F.trim(F.lower(F.col("channel"))))
        .withColumn("currency", F.trim(F.upper(F.col("currency"))))
        .withColumn("order_ts", F.try_to_timestamp("order_ts"))
        .withColumn("updated_at", F.try_to_timestamp("updated_at"))
        .withColumn("_promo", F.from_json(F.col("promo_json"), PROMO_SCHEMA))
        .withColumn("promo_code", F.col("_promo.code"))
        .withColumn("promo_pct", F.col("_promo.pct"))
        .drop("_promo")
    )


def latest_order_version(df: DataFrame) -> DataFrame:
    """Keep one row per ``order_id``: the latest ``updated_at``.

    Ties fall back to the newest load, then the source file, then the business
    columns, so the same input always gives the same result.
    """
    window = Window.partitionBy("order_id").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
        *[F.col(name).asc_nulls_last() for name in business_columns(df) if name != "order_id"],
    )
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def with_reason(df: DataFrame) -> DataFrame:
    """Add ``reason`` for the first failed check. It is null for a usable order."""
    return df.withColumn(
        "reason",
        F.when(F.col("customer_id").isNull(), F.lit(MISSING_CUSTOMER_ID)).when(
            F.col("order_ts").isNull(), F.lit(INVALID_ORDER_TS)
        ),
    )


def quarantine_rows(df: DataFrame, bronze_columns: list[str]) -> DataFrame:
    """Original bronze values plus ``reason``."""
    original = [F.col(f"{RAW_COLUMN}.{name}").alias(name) for name in bronze_columns]
    return df.select(*original, "reason")


def build_silver_orders(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return ``(orders, quarantine)`` from a bronze orders DataFrame."""
    bronze_columns = bronze.columns
    cleaned = clean_orders(drop_exact_duplicates(bronze))

    has_order_id = F.col("order_id").isNotNull()
    missing_order_id = cleaned.filter(~has_order_id).withColumn("reason", F.lit(MISSING_ORDER_ID))
    latest = with_reason(latest_order_version(cleaned.filter(has_order_id)))

    orders = latest.filter(F.col("reason").isNull()).drop(RAW_COLUMN, "reason")
    quarantine = quarantine_rows(missing_order_id, bronze_columns).unionByName(
        quarantine_rows(latest.filter(F.col("reason").isNotNull()), bronze_columns)
    )
    return orders, quarantine


def transform_orders(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """Read bronze orders and return ``(orders, quarantine)``."""
    return build_silver_orders(spark.table(BRONZE_TABLES["orders"]))
