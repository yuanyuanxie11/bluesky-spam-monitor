"""Snowflake helpers: connect with key-pair auth, create the RAW tables, insert rows."""
from __future__ import annotations

from contextlib import contextmanager

import snowflake.connector

from . import config

snowflake.connector.paramstyle = "qmark"

DB = config.SNOWFLAKE["database"]
RAW = config.SNOWFLAKE["schema"]

# Raw tables keep the API response untouched (RAW_JSON) plus a few columns needed to
# run the extractor incrementally. All cleaning happens later in dbt.
DDL = [
    f"CREATE DATABASE IF NOT EXISTS {DB}",
    f"CREATE SCHEMA IF NOT EXISTS {DB}.{RAW}",
    f"""CREATE TABLE IF NOT EXISTS {DB}.{RAW}.PLC_ACCOUNTS (
        DID VARCHAR, HANDLE VARCHAR, PDS_ENDPOINT VARCHAR, CREATED_AT TIMESTAMP_NTZ,
        PLC_CID VARCHAR, RAW_JSON VARCHAR, RUN_ID VARCHAR,
        LOADED_AT TIMESTAMP_NTZ DEFAULT CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)""",
    f"""CREATE TABLE IF NOT EXISTS {DB}.{RAW}.ACCOUNT_STATUS (
        DID VARCHAR, PDS_ENDPOINT VARCHAR, CHECKED_AT TIMESTAMP_NTZ, HTTP_STATUS NUMBER,
        IS_ACTIVE BOOLEAN, STATUS VARCHAR, ERROR VARCHAR, RAW_JSON VARCHAR, RUN_ID VARCHAR)""",
    f"""CREATE TABLE IF NOT EXISTS {DB}.{RAW}.PROFILE_SNAPSHOTS (
        DID VARCHAR, CHECKED_AT TIMESTAMP_NTZ, RAW_JSON VARCHAR, RUN_ID VARCHAR)""",
    f"""CREATE TABLE IF NOT EXISTS {DB}.{RAW}.POSTS (
        URI VARCHAR, DID VARCHAR, FETCHED_AT TIMESTAMP_NTZ, RAW_JSON VARCHAR, RUN_ID VARCHAR)""",
    f"""CREATE TABLE IF NOT EXISTS {DB}.{RAW}.EXTRACT_STATE (
        STATE_KEY VARCHAR, STATE_VALUE VARCHAR, UPDATED_AT TIMESTAMP_NTZ)""",
    f"""CREATE TABLE IF NOT EXISTS {DB}.{RAW}.EXTRACT_RUNS (
        RUN_ID VARCHAR, STEP VARCHAR, STARTED_AT TIMESTAMP_NTZ, FINISHED_AT TIMESTAMP_NTZ,
        ROWS_LOADED NUMBER, NOTE VARCHAR)""",
]


@contextmanager
def connect():
    params = {k: v for k, v in config.SNOWFLAKE.items() if v is not None}
    missing = [k for k in ("account", "user", "private_key_file") if k not in params]
    if missing:
        raise RuntimeError(f"Missing Snowflake settings in .env: {missing}")
    conn = snowflake.connector.connect(**params)
    try:
        yield conn
    finally:
        conn.close()


def setup(conn) -> None:
    cur = conn.cursor()
    for stmt in DDL:
        cur.execute(stmt)
    cur.execute(f"USE SCHEMA {DB}.{RAW}")


def query(conn, sql: str, params=None) -> list[tuple]:
    return conn.cursor().execute(sql, params or []).fetchall()


def insert_rows(conn, table: str, rows: list[dict], chunk: int = 2000) -> int:
    """Insert a list of dicts (same keys) into DB.RAW.<table>."""
    if not rows:
        return 0
    cols = list(rows[0].keys())
    sql = (f"INSERT INTO {DB}.{RAW}.{table} ({', '.join(cols)}) "
           f"VALUES ({', '.join(['?'] * len(cols))})")
    cur = conn.cursor()
    for i in range(0, len(rows), chunk):
        cur.executemany(sql, [tuple(r.get(c) for c in cols) for r in rows[i:i + chunk]])
    return len(rows)


def get_state(conn, key: str) -> str | None:
    rows = query(conn, f"SELECT STATE_VALUE FROM {DB}.{RAW}.EXTRACT_STATE WHERE STATE_KEY = ? "
                       "ORDER BY UPDATED_AT DESC LIMIT 1", [key])
    return rows[0][0] if rows else None


def set_state(conn, key: str, value: str) -> None:
    query(conn, f"DELETE FROM {DB}.{RAW}.EXTRACT_STATE WHERE STATE_KEY = ?", [key])
    query(conn, f"INSERT INTO {DB}.{RAW}.EXTRACT_STATE VALUES (?, ?, "
                "CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)", [key, value])
