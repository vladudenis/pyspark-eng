# Databricks notebook source
# ruff: noqa: E402, F821
"""Run the bronze load on Databricks (serverless or a cluster).

Open this notebook from the imported Git folder and run it. `spark` and
`dbutils` come from the notebook.
"""

import sys
from pathlib import Path

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
notebook_dir = Path("/Workspace") / notebook_path.lstrip("/")
src_root = notebook_dir.parent / "src"
if not src_root.is_dir():
    raise FileNotFoundError(f"Could not find {src_root}. Keep this notebook next to src.")

if str(src_root) not in sys.path:
    sys.path.insert(0, str(src_root))

# Reload project modules so a `git pull` takes effect without detaching the notebook.
for module_name in list(sys.modules):
    if module_name.split(".")[0] in {"pipeline", "ingestion", "config"}:
        del sys.modules[module_name]

# COMMAND ----------

from pipeline.runner import ingest_bronze

batch_id = ingest_bronze(spark)
print(batch_id)
