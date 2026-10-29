import json

import duckdb
import pandas as pd
from prefect import task
from prefect.cache_policies import NO_CACHE

from pipeline.config import DB_PATH, LOADED_MARKER, RAW_DIR
from pipeline.logs import TaskLog

# endpoint folder -> (raw table, how to get the natural key, how to get updated_at)
TABLES = {
    "commits": ("raw_commits", lambda r: r["sha"], lambda r: r["commit"]["committer"]["date"]),
    "pulls": ("raw_pull_requests", lambda r: r["number"], lambda r: r["updated_at"]),
    "reviews": ("raw_pr_reviews", lambda r: r["id"], lambda r: r.get("submitted_at")),
    "releases": ("raw_releases", lambda r: r["id"], lambda r: r.get("published_at")),
}


def sql(con, query, params=None):
    """Runs a query and reads the whole result (DuckDB 2.0 blocks a connection with an unread result)."""
    return con.execute(query, params or []).fetchall()


def create_tables(con):
    for table, _, _ in TABLES.values():
        sql(con, f"""
            create table if not exists {table} (
                repo varchar,
                id varchar,
                updated_at timestamp,
                fetched_at timestamp,
                source_file varchar,
                payload json,
                primary key (repo, id)
            )""")
    sql(con, """
        create table if not exists _load_state (
            repo varchar,
            endpoint varchar,
            watermark timestamp,
            row_count bigint,
            loaded_at timestamp,
            primary key (repo, endpoint)
        )""")


def read_landed_files():
    """Turns every page file into one row per record, keeping the newest copy of each (repo, id)."""
    rows = {endpoint: {} for endpoint in TABLES}
    for path in sorted(RAW_DIR.rglob("page_*.json")):
        try:
            page = json.loads(path.read_text())
        except json.JSONDecodeError as e:
            raise RuntimeError(f"Could not parse landed file {path}: {e}") from e
        endpoint = page["endpoint"]
        _, get_id, get_updated = TABLES[endpoint]
        for record in page["data"]:
            key = (page["repo"], str(get_id(record)))
            old = rows[endpoint].get(key)
            if old is None or page["fetched_at"] >= old["fetched_at"]:
                rows[endpoint][key] = {
                    "repo": page["repo"],
                    "id": key[1],
                    "updated_at": get_updated(record),
                    "fetched_at": page["fetched_at"],
                    "source_file": str(path),
                    "payload": json.dumps(record),
                }
    return {endpoint: pd.DataFrame(list(found.values())) for endpoint, found in rows.items()}


def count_rows(con, table):
    return sql(con, f"select count(*) from {table}")[0][0]


def upsert(con, table, df):
    """Inserts new rows and replaces existing ones with the same (repo, id), so reloading never duplicates."""
    for col in ["updated_at", "fetched_at"]:
        df[col] = pd.to_datetime(df[col], utc=True).dt.tz_localize(None)
    con.register("incoming", df)
    sql(con, f"""
        insert or replace into {table}
        select repo, id, updated_at, fetched_at, source_file, payload::json from incoming""")
    con.unregister("incoming")


@task(name="task2_load", retries=2, retry_delay_seconds=10, cache_policy=NO_CACHE)
def load():
    log = TaskLog("task2_load")
    if not RAW_DIR.exists():
        raise RuntimeError(f"No landed data in {RAW_DIR}; Task 1 must run first.")

    frames = read_landed_files()
    counts = {}
    with duckdb.connect(str(DB_PATH)) as con:
        create_tables(con)
        for endpoint, df in frames.items():
            table = TABLES[endpoint][0]
            before = count_rows(con, table)
            if not df.empty:
                upsert(con, table, df)
            counts[table] = count_rows(con, table)
            log.info(f"{table}: {len(df)} records in files, {before} rows before, {counts[table]} rows after")

        # only update the watermarks once every file above has loaded
        for endpoint, (table, _, _) in TABLES.items():
            sql(con, f"""
                insert or replace into _load_state
                select repo, ?, max(updated_at), count(*), current_timestamp::timestamp
                from {table} group by repo""", [endpoint])

    LOADED_MARKER.touch()
    log.info(f"Task 2 finished: everything in {RAW_DIR} is loaded, created {LOADED_MARKER}")
    return counts
