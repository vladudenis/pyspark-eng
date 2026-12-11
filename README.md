# PySpark practice environment

Local setup for PySpark practice. Python dependencies, Spark config, and sample CSV files. No application code is included.

## Requirements

- Python 3.11 or newer. This machine has Python 3.12.10.
- JDK 17, 21, or 25. PySpark 4.3 does not run on JDK 8, 11, or 18. Java 25 must be 25.0.3 or newer.

`java` on PATH is 25.0.3. `JAVA_HOME` currently points at JDK 18. Set it to JDK 25 before starting Spark:

```powershell
$env:JAVA_HOME = "C:\Program Files\Java\jdk-25.0.3"
$env:Path = "$env:JAVA_HOME\bin;" + $env:Path
```

## Install

From this directory:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Config and data

- `config/local.yaml` — local Spark settings (`master: local[*]`) and paths to the sample files.
- `config/example.yaml` — a template for a managed cluster. Leave `master` empty and replace the paths.
- `data/raw/customers.csv` and `data/raw/transactions.csv` — small fake extracts.
- `data/raw/top_spenders/` — Nordlicht extract. Tasks are in `exercises/top_spenders.md`.

`local[*]` runs Spark in one process on this computer. A remote cluster runs the work on executors. Point a copy of `example.yaml` at that environment and do not set a local master there.
