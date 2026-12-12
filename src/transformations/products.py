"""Bronze to silver transformations for products.

Rows are typed, one row per product is kept, and rows that cannot be used are
returned separately with a ``reason``. Quarantined rows keep the original bronze
values.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.settings import BRONZE_TABLES

MISSING_PRODUCT_ID = "missing_product_id"
MISSING_PRODUCT_NAME = "missing_product_name"
MISSING_CATEGORY = "missing_category"
INVALID_LIST_PRICE = "invalid_list_price"

RAW_COLUMN = "_raw"


def business_columns(df: DataFrame) -> list[str]:
    """Source columns, without the ingestion metadata."""
    return [name for name in df.columns if not name.startswith("_")]


def drop_exact_duplicates(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(business_columns(df))


def clean_products(df: DataFrame) -> DataFrame:
    """Type and trim the columns. A value that is not valid for its type becomes null."""
    return (
        df.withColumn(RAW_COLUMN, F.struct(*[F.col(name) for name in df.columns]))
        .withColumn("product_id", F.col("product_id").try_cast("int"))
        .withColumn("sku", F.trim(F.upper(F.col("sku"))))
        .withColumn("product_name", F.trim(F.lower(F.col("product_name"))))
        .withColumn("category", F.trim(F.col("category")))
        .withColumn("list_price_eur", F.col("list_price_eur").try_cast("decimal(12,2)"))
        .withColumn("is_active", F.lower(F.trim(F.col("is_active"))).try_cast("boolean"))
    )


def latest_product_version(df: DataFrame) -> DataFrame:
    """Keep one row per ``product_id``.

    The source has no ``updated_at``, so the newest load wins, then the source
    file, then the business columns. The same input always gives the same result.
    """
    window = Window.partitionBy("product_id").orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
        *[F.col(name).asc_nulls_last() for name in business_columns(df) if name != "product_id"],
    )
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def with_reason(df: DataFrame) -> DataFrame:
    """Add ``reason`` for the first failed check. It is null for a usable product."""
    return df.withColumn(
        "reason",
        F.when(F.col("product_name").isNull(), F.lit(MISSING_PRODUCT_NAME))
        .when(F.col("category").isNull(), F.lit(MISSING_CATEGORY))
        .when(
            F.col("list_price_eur").isNull() | (F.col("list_price_eur") < 0),
            F.lit(INVALID_LIST_PRICE),
        ),
    )


def quarantine_rows(df: DataFrame, bronze_columns: list[str]) -> DataFrame:
    """Original bronze values plus ``reason``."""
    original = [F.col(f"{RAW_COLUMN}.{name}").alias(name) for name in bronze_columns]
    return df.select(*original, "reason")


def build_silver_products(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return ``(products, quarantine)`` from a bronze products DataFrame."""
    bronze_columns = bronze.columns
    cleaned = clean_products(drop_exact_duplicates(bronze))

    has_product_id = F.col("product_id").isNotNull()
    missing_id = cleaned.filter(~has_product_id).withColumn("reason", F.lit(MISSING_PRODUCT_ID))
    latest = with_reason(latest_product_version(cleaned.filter(has_product_id)))

    products = latest.filter(F.col("reason").isNull()).drop(RAW_COLUMN, "reason")
    quarantine = quarantine_rows(missing_id, bronze_columns).unionByName(
        quarantine_rows(latest.filter(F.col("reason").isNotNull()), bronze_columns)
    )
    return products, quarantine


def transform_products(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """Read bronze products and return ``(products, quarantine)``."""
    return build_silver_products(spark.table(BRONZE_TABLES["products"]))
