import duckdb
import pandas as pd
from prefect import task
from prefect.cache_policies import NO_CACHE

from pipeline.config import DB_PATH
from pipeline.load import sql
from pipeline.logs import TaskLog

# metric in mart_health_inputs -> (dimension, +1 if higher is healthier, -1 if lower is healthier)
METRICS = {
    "commit_trend": ("activity", 1),
    "median_hours_to_first_review": ("responsiveness", -1),
    "pct_reviewed_within_7d": ("responsiveness", 1),
    "pct_merged_with_approval": ("responsiveness", 1),
    "merge_rate": ("throughput", 1),
    "median_hours_to_merge": ("throughput", -1),
    "pct_open_stale": ("backlog", -1),
    "releases_per_year": ("release_cadence", 1),
    "release_gap_cv": ("release_cadence", -1),
}

# How much each dimension counts toward the final score (adds up to 1)
WEIGHTS = {
    "responsiveness": 0.30,
    "throughput": 0.25,
    "activity": 0.15,
    "backlog": 0.15,
    "release_cadence": 0.15,
}

def standardize(inputs, log):
    """z-scores each metric across the repos, flipped so a higher z always means healthier."""
    z = pd.DataFrame(index=inputs.index)
    for metric, (_, direction) in METRICS.items():
        col = inputs[metric]
        if col.isna().any():
            log.warning(f"{metric} is missing for {list(col[col.isna()].index)}; scoring it as average (z = 0)")
        std = col.std(ddof=0)
        z[metric] = 0.0 if not std else direction * (col - col.mean()) / std
    return z.fillna(0.0)

def combine(z):
    """Averages the z-scores within each dimension, then takes the weighted sum of the dimensions."""
    ranking = pd.DataFrame({
        dim: z[[m for m, (d, _) in METRICS.items() if d == dim]].mean(axis=1)
        for dim in WEIGHTS
    })
    ranking["score"] = sum(ranking[dim] * weight for dim, weight in WEIGHTS.items())
    ranking["rank"] = ranking["score"].rank(ascending=False, method="min").astype(int)
    return ranking.sort_values("rank")

@task(name="task5_score", cache_policy=NO_CACHE)
def score():
    log = TaskLog("task5_score")
    with duckdb.connect(str(DB_PATH)) as con:
        inputs = con.execute("select * from mart_health_inputs").df().set_index("repo")
        log.info("Health inputs from mart_health_inputs:\n" + inputs[list(METRICS)].T.round(3).to_string())

        z = standardize(inputs, log)
        log.info("Standardized metrics (z-scores, higher = healthier):\n" + z.T.round(2).to_string())

        ranking = combine(z)
        log.info("Health ranking (dimension subscores are average z-scores):\n" + ranking.round(3).to_string())

        out = ranking.reset_index()
        con.register("ranking", out)
        sql(con, "create or replace table health_scores as "
                 "select *, current_timestamp::timestamp as scored_at from ranking")
        con.unregister("ranking")

    log.info(f"Task 5 finished: wrote {len(out)} rows to health_scores in {DB_PATH}")
    return out.to_dict("records")
