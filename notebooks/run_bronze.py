# Databricks notebook source
# ruff: noqa: E402, F821
"""Run the bronze load on a Databricks cluster.

Open this notebook from the imported Git folder and run it. `spark` and
`dbutils` come from the notebook.
"""

import sys
from pathlib import Path

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
notebook_dir = Path(notebook_path if notebook_path.startswith("/") else f"/{notebook_path}").parent
src_candidates = [
    notebook_dir / "src",
    Path("/Workspace") / str(notebook_dir).lstrip("/") / "src",
]
src_root = next((path for path in src_candidates if path.is_dir()), None)
if src_root is None:
    raise FileNotFoundError(
        "Could not find notebooks/src next to this notebook. Looked at: "
        + ", ".join(str(path) for path in src_candidates)
    )
sys.path.insert(0, str(src_root))

# COMMAND ----------

from pipeline.runner import ingest_bronze

batch_id = ingest_bronze(spark)
print(batch_id)
