"""Load the Nordlicht raw extracts into bronze."""

import os
import sys
from datetime import UTC, datetime
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

SRC_ROOT = Path(__file__).resolve().parents[1]
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from config.settings import BRONZE_SCHEMA, BRONZE_TABLES, CATALOG, RAW_FILES, RAW_SCHEMA  # noqa: E402
from ingestion.ingestion import ingest_csv  # noqa: E402

PROJECT_ROOT = SRC_ROOT.parents[1]
LOCAL_RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "top_spenders"


def running_on_databricks() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def _join(root: str, relative: str) -> str:
    return f"{root.rstrip('/')}/{relative}"


def _normalize(path: str) -> str:
    if path.startswith("dbfs:/Volumes/"):
        return path.removeprefix("dbfs:")
    return path


def _local_sources() -> dict[str, str | list[str]]:
    sources: dict[str, str | list[str]] = {}
    for name, relative in RAW_FILES.items():
        if isinstance(relative, list):
            sources[name] = [(LOCAL_RAW_ROOT / path).resolve().as_posix() for path in relative]
        else:
            sources[name] = (LOCAL_RAW_ROOT / relative).resolve().as_posix()
    return sources


def _volume_roots(spark: SparkSession) -> list[str]:
    pinned = os.environ.get("TOP_SPENDERS_RAW_VOLUME")
    if pinned:
        return [f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{pinned}"]

    volumes = spark.sql(f"SHOW VOLUMES IN {CATALOG}.{RAW_SCHEMA}")
    if "volume_name" in volumes.columns:
        name_column = "volume_name"
    elif "volumeName" in volumes.columns:
        name_column = "volumeName"
    else:
        raise RuntimeError(f"Unexpected SHOW VOLUMES columns: {volumes.columns}")

    return [f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{row[name_column]}" for row in volumes.collect()]


def _csv_paths(spark: SparkSession, root: str) -> list[str]:
    try:
        rows = (
            spark.read.format("binaryFile")
            .option("recursiveFileLookup", "true")
            .load(root)
            .select("path")
            .collect()
        )
    except AnalysisException:
        return []
    return [_normalize(row.path) for row in rows if row.path.lower().endswith(".csv")]


def _choose(found: list[str], relative: str) -> str:
    filename = relative.rsplit("/", 1)[-1]
    preferred = [path for path in found if path.endswith(relative)]
    if len(preferred) == 1:
        return preferred[0]
    if len(preferred) > 1:
        raise FileNotFoundError(f"Multiple files match {relative}: {preferred}")

    named = [path for path in found if path.endswith(f"/{filename}")]
    if len(named) == 1:
        return named[0]
    if not named:
        raise FileNotFoundError(f"No file named {filename} under volumes in {CATALOG}.{RAW_SCHEMA}")
    raise FileNotFoundError(f"Multiple files named {filename}: {named}")


def _databricks_sources(spark: SparkSession) -> dict[str, str | list[str]]:
    override = os.environ.get("TOP_SPENDERS_RAW_ROOT")
    if override:
        sources: dict[str, str | list[str]] = {}
        for name, relative in RAW_FILES.items():
            if isinstance(relative, list):
                sources[name] = [_join(override, path) for path in relative]
            else:
                sources[name] = _join(override, relative)
        return sources

    roots = _volume_roots(spark)
    if not roots:
        raise FileNotFoundError(
            f"No volumes in {CATALOG}.{RAW_SCHEMA}. "
            "Upload the raw CSVs into a volume in that schema."
        )

    found: list[str] = []
    for root in roots:
        found.extend(_csv_paths(spark, root))
    if not found:
        raise FileNotFoundError(
            f"No CSV files in {roots}. "
            f"Upload the raw extracts into a volume in {CATALOG}.{RAW_SCHEMA}."
        )

    sources: dict[str, str | list[str]] = {}
    for name, relative in RAW_FILES.items():
        if isinstance(relative, list):
            sources[name] = [_choose(found, path) for path in relative]
        else:
            sources[name] = _choose(found, relative)
    return sources


def resolve_sources(spark: SparkSession) -> dict[str, str | list[str]]:
    """Return the CSV path or paths for each bronze table."""
    if running_on_databricks():
        return _databricks_sources(spark)
    return _local_sources()


def ingest_bronze(spark: SparkSession, batch_id: str | None = None) -> str:
    """Overwrite every bronze table from the raw extracts.

    Locally this reads ``data/raw/top_spenders``. On Databricks it reads the
    CSVs from volumes in ``top_spenders.raw``. The two order extracts are
    written together to ``bronze.orders``. Returns the batch id.
    """
    if batch_id is None:
        batch_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")

    if running_on_databricks():
        spark.sql(f"USE CATALOG {CATALOG}")
        spark.sql(f"USE SCHEMA {BRONZE_SCHEMA}")

    sources = resolve_sources(spark)
    for name, path in sources.items():
        table_name = BRONZE_TABLES[name]
        print(f"Reading {path}")
        ingest_csv(spark, path, table_name, batch_id, "overwrite")
        print(f"Wrote {table_name}")

    return batch_id


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    print(ingest_bronze(spark))


if __name__ == "__main__":
    main()
