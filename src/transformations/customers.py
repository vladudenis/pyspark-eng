"""Bronze to silver transformations for customers.

Validation of country and status is left to a later step. These functions clean
the values, split off rows without a usable ``customer_id``, and keep the latest
version of each customer.
"""

from itertools import chain

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.settings import BRONZE_TABLES

COUNTRY_CODES = {
    "austria": "AT",
    "at": "AT",
    "germany": "DE",
    "deutschland": "DE",
    "de": "DE",
    "switzerland": "CH",
    "schweiz": "CH",
    "ch": "CH",
}

MISSING_CUSTOMER_ID = "missing_customer_id"

def country_code(country: str) -> Column:
    """Map a country name or code to its ISO code. Unknown values are upper-cased."""
    pairs = chain.from_iterable(COUNTRY_CODES.items())
    country_map = F.create_map(*[F.lit(item) for item in pairs])
    cleaned = F.trim(F.col(country))
    return F.coalesce(country_map[F.lower(cleaned)], F.upper(cleaned))


def business_columns(df: DataFrame) -> list[str]:
    """Source columns, without the ingestion metadata."""
    return [name for name in df.columns if not name.startswith("_")]


def drop_exact_duplicates(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(business_columns(df))


def split_missing_customer_id(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return ``(usable, quarantined)``. Quarantined rows keep their original values."""
    has_id = F.col("customer_id").try_cast("int").isNotNull()
    usable = df.filter(has_id)
    quarantined = df.filter(~has_id).withColumn("reason", F.lit(MISSING_CUSTOMER_ID))
    return usable, quarantined


def clean_customers(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("customer_id", F.col("customer_id").try_cast("int"))
        .withColumn("full_name", F.trim(F.col("full_name")))
        .withColumn("country", country_code("country"))
        .withColumn("email", F.trim(F.col("email")))
        .withColumn("segment", F.lower(F.trim(F.col("segment"))))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
    )


def latest_customer_version(df: DataFrame) -> DataFrame:
    """Keep one row per ``customer_id``: the latest ``updated_at``.

    Ties fall back to the newest load, then the source file, then the business
    columns, so the same input always gives the same result.
    """
    window = Window.partitionBy("customer_id").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
        *[F.col(name).asc_nulls_last() for name in business_columns(df) if name != "customer_id"],
    )
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def build_silver_customers(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return ``(customers, quarantine)`` from a bronze customers DataFrame."""
    usable, quarantined = split_missing_customer_id(drop_exact_duplicates(bronze))
    customers = latest_customer_version(clean_customers(usable))
    return customers, quarantined


def transform_customers(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """Read bronze customers and return ``(customers, quarantine)``."""
    return build_silver_customers(spark.table(BRONZE_TABLES["customers"]))
