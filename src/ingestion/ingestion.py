"""Load raw CSV files into bronze Delta tables."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

WRITE_MODES = ("append", "overwrite")


def ingest_csv(
    spark: SparkSession,
    file_path: str | list[str],
    table_name: str,
    batch_id: str,
    mode: str,
) -> DataFrame:
    """Read headered CSVs as strings and write them to one Delta table.

    ``file_path`` is one file or a list of files. A list is read as one
    dataset, so rows from every file land in ``table_name``. Source columns
    stay as they appear in the file, including empty fields. Each row gets
    ``_source_file``, ``_ingested_at``, ``_ingestion_date``, and ``_batch_id``.
    ``mode`` is ``append`` or ``overwrite``.
    """
    if mode not in WRITE_MODES:
        raise ValueError(f"mode must be 'append' or 'overwrite', got {mode!r}")

    source = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", False)
        .option("escape", '"')
        .option("nullValue", "\u0000")
        .option("emptyValue", "")
        .load(file_path)
    )

    ingested = (
        source.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingestion_date", F.to_date(F.col("_ingested_at")))
        .withColumn("_batch_id", F.lit(str(batch_id)))
    )

    writer = ingested.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(table_name)
    return ingested
