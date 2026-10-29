import os
import subprocess
from pathlib import Path

from prefect import task
from prefect.cache_policies import NO_CACHE

from pipeline.config import DB_PATH, LOG_DIR
from pipeline.logs import TaskLog

DBT_DIR = Path(__file__).resolve().parent.parent

@task(name="task3_dbt", cache_policy=NO_CACHE)
def transform():
    """Runs dbt build. Fails the flow if any model or test fails."""
    log = TaskLog("task3_dbt")
    env = {**os.environ, "DP2_DB_PATH": str(DB_PATH.resolve())}
    cmd = ["dbt", "--no-use-colors", "build",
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
