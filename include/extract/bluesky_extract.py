"""Extract new Bluesky accounts and their early activity into Snowflake (BLUESKY.RAW).

Steps (each can run alone; Airflow runs them in this order every few hours):
  setup     create the database, schema and raw tables
  accounts  new Bluesky-hosted accounts from the PLC directory (incremental by hour)
  status    re-check every young account's status on its server (active / takendown / ...)
  profiles  profile snapshots (followers, follows, posts, labels) of active young accounts
  posts     the posts of active accounts in their first days, captured before any takedown

Examples:
  python -m include.extract.bluesky_extract setup
  python -m include.extract.bluesky_extract accounts --backfill-days 10
  python -m include.extract.bluesky_extract all
"""
from __future__ import annotations

import argparse
import json
import logging
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from . import bluesky_api as api
from . import config
from . import snowflake_io as sf

log = logging.getLogger("bluesky_extract")
RAW = f"{sf.DB}.{sf.RAW}"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _floor_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def _log_run(conn, run_id, step, started, rows, note=""):
    sf.insert_rows(conn, "EXTRACT_RUNS", [{
        "RUN_ID": run_id, "STEP": step, "STARTED_AT": _iso(started), "FINISHED_AT": _iso(_now()),
        "ROWS_LOADED": rows, "NOTE": note[:1000]}])
    log.info("%-8s loaded %s rows %s", step, rows, note)


# ---------------------------------------------------------------------------------------
def step_accounts(conn, run_id: str, backfill_days: int | None = None) -> int:
    """Sample new accounts hour by hour, from the saved cursor up to the last full hour."""
    started = _now()
    end = _floor_hour(started)
    cursor = sf.get_state(conn, "plc_hour_cursor")
    if backfill_days:
        start = _floor_hour(started - timedelta(days=backfill_days))
    elif cursor:
        start = datetime.fromisoformat(cursor.replace("Z", "+00:00"))
    else:
        start = end - timedelta(hours=3)
    hours = []
    h = start
    while h < end:
        hours.append(h)
        h += timedelta(hours=1)

    def sample_hour(hour: datetime) -> list[dict]:
        rows, after, hour_end = [], _iso(hour), hour + timedelta(hours=1)
        for _ in range(config.PLC_PAGES_PER_HOUR):
            page = api.plc_export_page(after)
            if not page:
                break
            for op in page:
                created = datetime.fromisoformat(op["createdAt"].replace("Z", "+00:00"))
                if created >= hour_end:
                    return rows
                row = api.parse_new_bluesky_account(op)
                if row:
                    rows.append(row)
            after = page[-1]["createdAt"]
        return rows

    rows: list[dict] = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        for hour_rows in pool.map(sample_hour, hours):
            rows.extend(hour_rows)
    seen, unique = set(), []
    for r in rows:
        if r["DID"] not in seen:
            seen.add(r["DID"])
            unique.append({**r, "RUN_ID": run_id})
    n = sf.insert_rows(conn, "PLC_ACCOUNTS", unique)
    if hours:  # next run continues from the last full hour sampled here
        sf.set_state(conn, "plc_hour_cursor", _iso(end))
    _log_run(conn, run_id, "accounts", started, n, f"{len(hours)} hours sampled")
    return n


def step_status(conn, run_id: str) -> int:
    """Check the status of every account younger than STATUS_WINDOW_DAYS (not yet deleted)."""
    started = _now()
    targets = sf.query(conn, f"""
        WITH latest AS (
            SELECT DID, STATUS FROM {RAW}.ACCOUNT_STATUS
            QUALIFY ROW_NUMBER() OVER (PARTITION BY DID ORDER BY CHECKED_AT DESC) = 1)
        SELECT a.DID, ANY_VALUE(a.PDS_ENDPOINT)
        FROM {RAW}.PLC_ACCOUNTS a LEFT JOIN latest l ON a.DID = l.DID
        WHERE a.CREATED_AT >= DATEADD(day, -{config.STATUS_WINDOW_DAYS}, SYSDATE())
          AND COALESCE(l.STATUS, '') <> 'deleted'
        GROUP BY a.DID""")
    with ThreadPoolExecutor(max_workers=config.MAX_WORKERS) as pool:
        rows = list(pool.map(lambda t: {**api.repo_status(t[0], t[1]), "RUN_ID": run_id}, targets))
    n = sf.insert_rows(conn, "ACCOUNT_STATUS", rows)
    counts: dict[str, int] = {}
    for r in rows:
        counts[r["STATUS"]] = counts.get(r["STATUS"], 0) + 1
    _log_run(conn, run_id, "status", started, n, json.dumps(counts))
    return n


def _active_young_dids(conn, max_age_sql: str) -> list[str]:
    return [r[0] for r in sf.query(conn, f"""
        WITH latest AS (
            SELECT DID, STATUS FROM {RAW}.ACCOUNT_STATUS
            QUALIFY ROW_NUMBER() OVER (PARTITION BY DID ORDER BY CHECKED_AT DESC) = 1)
        SELECT DISTINCT a.DID FROM {RAW}.PLC_ACCOUNTS a JOIN latest l ON a.DID = l.DID
        WHERE l.STATUS = 'active' AND a.CREATED_AT >= {max_age_sql}""")]


def step_profiles(conn, run_id: str) -> int:
    """Snapshot the profile of every active account younger than STATUS_WINDOW_DAYS."""
    started = _now()
    dids = _active_young_dids(conn, f"DATEADD(day, -{config.STATUS_WINDOW_DAYS}, SYSDATE())")
    batches = [dids[i:i + 25] for i in range(0, len(dids), 25)]
    checked_at = _iso(started)
    rows = []
    with ThreadPoolExecutor(max_workers=config.MAX_WORKERS) as pool:
        for profiles in pool.map(api.get_profiles, batches):
            rows += [{"DID": p["did"], "CHECKED_AT": checked_at, "RAW_JSON": json.dumps(p),
                      "RUN_ID": run_id} for p in profiles]
    n = sf.insert_rows(conn, "PROFILE_SNAPSHOTS", rows)
    _log_run(conn, run_id, "profiles", started, n, f"{len(dids)} active accounts")
    return n


def step_posts(conn, run_id: str) -> int:
    """Capture the posts of active accounts younger than POSTS_WINDOW_HOURS that have posted."""
    started = _now()
    dids = sf.query(conn, f"""
        WITH latest_status AS (
            SELECT DID, STATUS FROM {RAW}.ACCOUNT_STATUS
            QUALIFY ROW_NUMBER() OVER (PARTITION BY DID ORDER BY CHECKED_AT DESC) = 1),
        latest_profile AS (
            SELECT DID, TRY_PARSE_JSON(RAW_JSON):postsCount::INT AS POSTS FROM {RAW}.PROFILE_SNAPSHOTS
            QUALIFY ROW_NUMBER() OVER (PARTITION BY DID ORDER BY CHECKED_AT DESC) = 1)
        SELECT DISTINCT a.DID
        FROM {RAW}.PLC_ACCOUNTS a
        JOIN latest_status s ON a.DID = s.DID
        JOIN latest_profile p ON a.DID = p.DID
        WHERE s.STATUS = 'active' AND p.POSTS > 0
          AND a.CREATED_AT >= DATEADD(hour, -{config.POSTS_WINDOW_HOURS}, SYSDATE())""")
    dids = [d[0] for d in dids]
    known = {r[0] for r in sf.query(conn, f"SELECT DISTINCT URI FROM {RAW}.POSTS "
                                          f"WHERE FETCHED_AT >= DATEADD(day, -{config.STATUS_WINDOW_DAYS}, SYSDATE())")}
    fetched_at = _iso(started)
    rows = []
    with ThreadPoolExecutor(max_workers=config.MAX_WORKERS) as pool:
        for did, posts in zip(dids, pool.map(api.get_author_posts, dids)):
            rows += [{"URI": p["uri"], "DID": did, "FETCHED_AT": fetched_at,
                      "RAW_JSON": json.dumps(p), "RUN_ID": run_id}
                     for p in posts if p["uri"] not in known]
    n = sf.insert_rows(conn, "POSTS", rows)
    _log_run(conn, run_id, "posts", started, n, f"{len(dids)} accounts with posts")
    return n


STEPS = {"accounts": step_accounts, "status": step_status, "profiles": step_profiles, "posts": step_posts}


def run(step: str, backfill_days: int | None = None) -> None:
    run_id = f"{_now():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    with sf.connect() as conn:
        sf.setup(conn)
        if step == "setup":
            log.info("Raw tables are ready in %s", RAW)
            return
        for name in (STEPS if step == "all" else [step]):
            if name == "accounts":
                step_accounts(conn, run_id, backfill_days)
            else:
                STEPS[name](conn, run_id)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["setup", "all", *STEPS])
    parser.add_argument("--backfill-days", type=int, default=None,
                        help="accounts step only: sample this many past days instead of using the cursor")
    args = parser.parse_args()
    run(args.step, args.backfill_days)


if __name__ == "__main__":
    main()
