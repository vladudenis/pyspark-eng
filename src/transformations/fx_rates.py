"""Bronze to silver transformations for FX rates.

A rate is identified by ``rate_date`` and ``currency``. Rows are typed, one row
per rate is kept, and rows that cannot be used are returned separately with a
``reason``. Quarantined rows keep the original bronze values.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config.settings import BRONZE_TABLES

INVALID_RATE_DATE = "invalid_rate_date"
INVALID_CURRENCY = "invalid_currency"
INVALID_EUR_PER_UNIT = "invalid_eur_per_unit"

RAW_COLUMN = "_raw"

KEY_COLUMNS = ["rate_date", "currency"]


def business_columns(df: DataFrame) -> list[str]:
    """Source columns, without the ingestion metadata."""
    return [name for name in df.columns if not name.startswith("_")]


def drop_exact_duplicates(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(business_columns(df))


def clean_fx_rates(df: DataFrame) -> DataFrame:
    """Type and normalise the columns. A value that is not valid for its type becomes null."""
    currency = F.upper(F.trim(F.col("currency")))
    return (
        df.withColumn(RAW_COLUMN, F.struct(*[F.col(name) for name in df.columns]))
        .withColumn("rate_date", F.trim(F.col("rate_date")).try_cast("date"))
        .withColumn("currency", F.when(currency == "", None).otherwise(currency))
        .withColumn("eur_per_unit", F.col("eur_per_unit").try_cast("decimal(18,8)"))
    )


def key_reason(df: DataFrame) -> DataFrame:
    """Add ``reason`` when the key cannot identify a rate (needs a date and a 3-letter code)."""
    return df.withColumn(
        "reason",
        F.when(F.col("rate_date").isNull(), F.lit(INVALID_RATE_DATE)).when(
            F.col("currency").isNull() | (F.length("currency") != 3), F.lit(INVALID_CURRENCY)
        ),
    )


def latest_rate_version(df: DataFrame) -> DataFrame:
    """Keep one row per ``rate_date`` and ``currency``.

    The source has no ``updated_at``, so the newest load wins, then the source
    file, then the business columns. The same input always gives the same result.
    """
    window = Window.partitionBy(*KEY_COLUMNS).orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
        *[F.col(name).asc_nulls_last() for name in business_columns(df) if name not in KEY_COLUMNS],
    )
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def with_rate_reason(df: DataFrame) -> DataFrame:
    """Add ``reason`` when the rate itself is not a positive number."""
    return df.withColumn(
        "reason",
        F.when(
            F.col("eur_per_unit").isNull() | (F.col("eur_per_unit") <= 0),
            F.lit(INVALID_EUR_PER_UNIT),
        ),
    )


def quarantine_rows(df: DataFrame, bronze_columns: list[str]) -> DataFrame:
    """Original bronze values plus ``reason``."""
    original = [F.col(f"{RAW_COLUMN}.{name}").alias(name) for name in bronze_columns]
    return df.select(*original, "reason")


def build_silver_fx_rates(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return ``(fx_rates, quarantine)`` from a bronze FX rates DataFrame."""
    bronze_columns = bronze.columns
    keyed = key_reason(clean_fx_rates(drop_exact_duplicates(bronze)))

    bad_key = keyed.filter(F.col("reason").isNotNull())
    latest = with_rate_reason(latest_rate_version(keyed.filter(F.col("reason").isNull())))

    fx_rates = latest.filter(F.col("reason").isNull()).drop(RAW_COLUMN, "reason")
    quarantine = quarantine_rows(bad_key, bronze_columns).unionByName(
        quarantine_rows(latest.filter(F.col("reason").isNotNull()), bronze_columns)
    )
    return fx_rates, quarantine


def transform_fx_rates(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """Read bronze FX rates and return ``(fx_rates, quarantine)``."""
    return build_silver_fx_rates(spark.table(BRONZE_TABLES["fx_rates"]))
