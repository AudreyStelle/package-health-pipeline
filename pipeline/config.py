import os
from pathlib import Path

# Defaults are the full project settings. For quick tests, override them, e.g.:
#   DP2_START=2026-01-01T00:00:00Z DP2_REPOS=dask/dask python main.py
REPOS = os.environ.get("DP2_REPOS", "scikit-learn/scikit-learn,dask/dask,plotly/plotly.py").split(",")
WINDOW_START = os.environ.get("DP2_START", "2024-01-01T00:00:00Z")

API = "https://api.github.com"
RAW_DIR = Path("data/raw")
LOADED_MARKER = RAW_DIR / "_LOADED"
DB_PATH = Path("packages.duckdb")
LOG_DIR = Path("logs")
