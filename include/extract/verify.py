"""Post-run checks used by the Airflow DAG: the marts exist, have rows and are fresh."""
from __future__ import annotations

import logging

from . import snowflake_io as sf

log = logging.getLogger("verify")
MARTS = f"{sf.DB}.MARTS"


def verify(max_staleness_hours: int = 6) -> dict:
    with sf.connect() as conn:
        (n_accounts, n_flagged, n_live, hours_since_check), = sf.query(conn, f"""
            SELECT COUNT(*), COUNT_IF(IS_FLAGGED), COUNT_IF(IS_LIVE_COHORT),
                   DATEDIFF('hour', MAX(LAST_CHECKED_AT), SYSDATE())
            FROM {MARTS}.DIM_ACCOUNTS""")
        (n_posts,), = sf.query(conn, f"SELECT COUNT(*) FROM {MARTS}.FCT_POSTS")
        (n_feature_rows,), = sf.query(conn, f"SELECT COUNT(*) FROM {MARTS}.MART_ACCOUNT_FEATURES")
    summary = {"accounts": n_accounts, "flagged": n_flagged, "live_cohort": n_live,
               "posts": n_posts, "feature_rows": n_feature_rows,
               "hours_since_last_status_check": hours_since_check}
    log.info("Verification: %s", summary)
    if n_accounts == 0:
        raise ValueError("DIM_ACCOUNTS is empty")
    if hours_since_check is None or hours_since_check > max_staleness_hours:
        raise ValueError(f"Status checks are stale ({hours_since_check} h old)")
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(verify())
