"""Bronze to silver transformations for order lines.

Rows are typed, the latest version of each line is kept, and rows that cannot be
used are returned separately with a ``reason``. Quarantined rows keep the
original bronze values. Checks that need other tables, such as whether the order
or product exists, belong to a later step.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.settings import BRONZE_TABLES

MISSING_LINE_ID = "missing_line_id"
MISSING_ORDER_ID = "missing_order_id"
MISSING_PRODUCT_ID = "missing_product_id"
INVALID_QUANTITY = "invalid_quantity"
INVALID_UNIT_PRICE = "invalid_unit_price"

RAW_COLUMN = "_raw"


def business_columns(df: DataFrame) -> list[str]:
    """Source columns, without the ingestion metadata."""
    return [name for name in df.columns if not name.startswith("_")]


def drop_exact_duplicates(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(business_columns(df))


def clean_order_lines(df: DataFrame) -> DataFrame:
    """Type the columns. A value that is not a valid number becomes null."""
    return (
        df.withColumn(RAW_COLUMN, F.struct(*[F.col(name) for name in df.columns]))
        .withColumn("line_id", F.col("line_id").try_cast("int"))
        .withColumn("order_id", F.col("order_id").try_cast("int"))
        .withColumn("product_id", F.col("product_id").try_cast("int"))
        .withColumn("quantity", F.col("quantity").try_cast("int"))
        .withColumn("unit_price", F.col("unit_price").try_cast("decimal(12,2)"))
        .withColumn("updated_at", F.try_to_timestamp("updated_at"))
    )


def latest_line_version(df: DataFrame) -> DataFrame:
    """Keep one row per ``line_id``: the latest ``updated_at``.

    Ties fall back to the newest load, then the source file, then the business
    columns, so the same input always gives the same result.
    """
    window = Window.partitionBy("line_id").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
        *[F.col(name).asc_nulls_last() for name in business_columns(df) if name != "line_id"],
    )
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def with_reason(df: DataFrame) -> DataFrame:
    """Add ``reason`` for the first failed check. It is null for a usable line."""
    return df.withColumn(
        "reason",
        F.when(F.col("order_id").isNull(), F.lit(MISSING_ORDER_ID))
        .when(F.col("product_id").isNull(), F.lit(MISSING_PRODUCT_ID))
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit(INVALID_QUANTITY))
        .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), F.lit(INVALID_UNIT_PRICE)),
    )


def quarantine_rows(df: DataFrame, bronze_columns: list[str]) -> DataFrame:
    """Original bronze values plus ``reason``."""
    original = [F.col(f"{RAW_COLUMN}.{name}").alias(name) for name in bronze_columns]
    return df.select(*original, "reason")


def build_silver_order_lines(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return ``(order_lines, quarantine)`` from a bronze order lines DataFrame."""
    bronze_columns = bronze.columns
    cleaned = clean_order_lines(drop_exact_duplicates(bronze))

    has_line_id = F.col("line_id").isNotNull()
    missing_line_id = cleaned.filter(~has_line_id).withColumn("reason", F.lit(MISSING_LINE_ID))
    latest = with_reason(latest_line_version(cleaned.filter(has_line_id)))

    order_lines = latest.filter(F.col("reason").isNull()).drop(RAW_COLUMN, "reason")
    quarantine = quarantine_rows(missing_line_id, bronze_columns).unionByName(
        quarantine_rows(latest.filter(F.col("reason").isNotNull()), bronze_columns)
    )
    return order_lines, quarantine


def transform_order_lines(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """Read bronze order lines and return ``(order_lines, quarantine)``."""
    return build_silver_order_lines(spark.table(BRONZE_TABLES["order_lines"]))
