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

Sources = dict[str, str | list[str]]


def running_on_databricks() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def _relative_paths(relative: str | list[str]) -> list[str]:
    return relative if isinstance(relative, list) else [relative]


def _sources_under(root: Path) -> Sources:
    sources: Sources = {}
    for name, relative in RAW_FILES.items():
        paths = [(root / path).as_posix() for path in _relative_paths(relative)]
        sources[name] = paths if isinstance(relative, list) else paths[0]
    return sources


def _local_sources() -> Sources:
    return _sources_under(LOCAL_RAW_ROOT.resolve())


def _volume_names(spark: SparkSession) -> list[str]:
    """Configured volume first, then every other volume in the raw schema."""
    names = [os.environ.get("TOP_SPENDERS_RAW_VOLUME", RAW_VOLUME)]
    volumes = spark.sql(f"SHOW VOLUMES IN {CATALOG}.{RAW_SCHEMA}")
    column = "volume_name" if "volume_name" in volumes.columns else volumes.columns[2]
    for row in volumes.collect():
        if row[column] not in names:
            names.append(row[column])
    return names


def _csv_files(root: Path) -> list[Path]:
    """Every CSV under ``root``. Volumes are mounted as ordinary folders."""
    if not root.is_dir():
        return []
    return sorted(path for path in root.rglob("*") if path.suffix.lower() == ".csv")


def _choose(found: list[Path], relative: str) -> Path:
    filename = relative.rsplit("/", 1)[-1]
    exact = [path for path in found if path.as_posix().endswith(f"/{relative}")]
    if len(exact) == 1:
        return exact[0]
    named = [path for path in found if path.name == filename]
    if len(named) == 1:
        return named[0]
    raise FileNotFoundError(f"Expected one {filename}, found {named or exact}")


def _sources_from_files(found: list[Path]) -> Sources:
    sources: Sources = {}
    for name, relative in RAW_FILES.items():
        paths = [_choose(found, path).as_posix() for path in _relative_paths(relative)]
        sources[name] = paths if isinstance(relative, list) else paths[0]
    return sources


def _databricks_sources(spark: SparkSession) -> Sources:
    override = os.environ.get("TOP_SPENDERS_RAW_ROOT")
    roots = (
        [Path(override)]
        if override
        else [Path(f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{name}") for name in _volume_names(spark)]
    )

    report: list[str] = []
    for root in roots:
        found = _csv_files(root)
        if not found:
            top_level = sorted(path.name for path in root.iterdir()) if root.is_dir() else None
            report.append(f"{root}: no CSV files (top level: {top_level})")
            continue
        try:
            return _sources_from_files(found)
        except FileNotFoundError as error:
            report.append(f"{root}: {error}")

    raise FileNotFoundError("Raw files not found.\n" + "\n".join(report))


def resolve_sources(spark: SparkSession) -> Sources:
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
