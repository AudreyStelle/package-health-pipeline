import os
import shutil
import subprocess
import sys
from pathlib import Path

from prefect import task
from prefect.cache_policies import NO_CACHE

from pipeline.config import DB_PATH, LOG_DIR
from pipeline.logs import TaskLog

DBT_DIR = Path(__file__).resolve().parent.parent

def find_dbt():
    """Uses the dbt installed next to the running Python (the venv), even if the venv isn't activated."""
    beside_python = Path(sys.executable).parent / "dbt"
    if beside_python.exists():
        return str(beside_python)
    found = shutil.which("dbt")
    if not found:
        raise RuntimeError("dbt not found. Activate the venv (source .venv/bin/activate) "
                           "or install it with pip install -r requirements.txt")
    return found

@task(name="task3_dbt", cache_policy=NO_CACHE)
def transform():
    """Runs dbt build. Fails the flow if any model or test fails."""
    log = TaskLog("task3_dbt")
    env = {**os.environ, "DP2_DB_PATH": str(DB_PATH.resolve())}
    cmd = [find_dbt(), "--no-use-colors", "build",
           "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
           "--log-path", str((LOG_DIR / "dbt").resolve())]
    log.info(f"Running: {' '.join(cmd)}")

    result = subprocess.run(cmd, capture_output=True, text=True, env=env)
    for line in result.stdout.splitlines():
        log.info(line)
    if result.returncode != 0:
        raise RuntimeError(f"dbt build failed with exit code {result.returncode}: {result.stderr[-500:]}")

    log.info("Task 3 finished: every dbt model and test passed")
    return result.returncode
