import os
from pathlib import Path

# Defaults are the full project settings. For quick tests, override them, e.g.:
#   DP2_START=2026-01-01T00:00:00Z DP2_REPOS=dask/dask python main.py
REPOS = os.environ.get("DP2_REPOS", "scikit-learn/scikit-learn,dask/dask,plotly/plotly.py").split(",")
WINDOW_START = os.environ.get("DP2_START", "2024-01-01T00:00:00Z")

# DP2_SANDBOX=sandbox puts data, the database and logs in a separate test folder
ROOT = Path(os.environ.get("DP2_SANDBOX", "."))

API = "https://api.github.com"
RAW_DIR = ROOT / "data" / "raw"
LOADED_MARKER = RAW_DIR / "_LOADED"
DB_PATH = ROOT / "packages.duckdb"
LOG_DIR = ROOT / "logs"

# DP2_CONCURRENT=0 fetches one repo at a time (used to compare runtimes)
CONCURRENT = os.environ.get("DP2_CONCURRENT", "1") == "1"
# DP2_PR_SOURCE=rest uses the REST API for PRs and reviews instead (used to compare)
PR_SOURCE = os.environ.get("DP2_PR_SOURCE", "graphql")
