"""Load the Nordlicht raw extracts into bronze."""

import os
import sys
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

SRC_ROOT = Path(__file__).resolve().parents[1]
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from config.settings import (  # noqa: E402
    BRONZE_SCHEMA,
    BRONZE_TABLES,
    CATALOG,
    RAW_FILES,
    RAW_SCHEMA,
    RAW_VOLUME,
)
from ingestion.ingestion import ingest_csv  # noqa: E402

PROJECT_ROOT = SRC_ROOT.parents[1]
LOCAL_RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "top_spenders"


def running_on_databricks() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def _join(root: str, relative: str) -> str:
    return f"{root.rstrip('/')}/{relative}"


def _normalize(path: str) -> str:
    if path.startswith("dbfs:"):
        return path.removeprefix("dbfs:")
    return path


def _dbutils(spark: SparkSession):
    from pyspark.dbutils import DBUtils

    return DBUtils(spark)


def _exists(spark: SparkSession, path: str) -> bool:
    try:
        _dbutils(spark).fs.ls(path)
    except Exception:
        return False
    return True


def _sources_under(root: str) -> dict[str, str | list[str]]:
    sources: dict[str, str | list[str]] = {}
    for name, relative in RAW_FILES.items():
        if isinstance(relative, list):
            sources[name] = [_join(root, path) for path in relative]
        else:
            sources[name] = _join(root, relative)
    return sources


def _flat_paths(sources: dict[str, str | list[str]]) -> list[str]:
    paths: list[str] = []
    for path in sources.values():
        if isinstance(path, list):
            paths.extend(path)
        else:
            paths.append(path)
    return paths


def _local_sources() -> dict[str, str | list[str]]:
    sources: dict[str, str | list[str]] = {}
    for name, relative in RAW_FILES.items():
        if isinstance(relative, list):
            sources[name] = [(LOCAL_RAW_ROOT / path).resolve().as_posix() for path in relative]
        else:
            sources[name] = (LOCAL_RAW_ROOT / relative).resolve().as_posix()
    return sources


def _raw_root() -> str:
    override = os.environ.get("TOP_SPENDERS_RAW_ROOT")
    if override:
        return override.rstrip("/")
    volume = os.environ.get("TOP_SPENDERS_RAW_VOLUME", RAW_VOLUME)
    return f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{volume}"


def _csv_paths(spark: SparkSession, root: str) -> list[str]:
    """List CSV files under a volume. Spark's binary reader does not recurse volumes."""
    dbutils = _dbutils(spark)
    found: list[str] = []
    pending = [root]
    seen: set[str] = set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        for entry in dbutils.fs.ls(current):
            path = _normalize(entry.path).rstrip("/")
            if entry.isDir():
                pending.append(path)
            elif path.lower().endswith(".csv"):
                found.append(path)
    return found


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
    root = _raw_root()
    for prefix in ("", "top_spenders", "data/raw/top_spenders"):
        candidate = root if prefix == "" else _join(root, prefix)
        sources = _sources_under(candidate)
        if all(_exists(spark, path) for path in _flat_paths(sources)):
            return sources

    found = _csv_paths(spark, root)
    if not found:
        names = [entry.name for entry in _dbutils(spark).fs.ls(root)]
        raise FileNotFoundError(f"No CSV files under {root}. Entries there: {names}")

    sources = {}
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
