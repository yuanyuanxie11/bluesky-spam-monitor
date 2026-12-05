"""Bluesky Spam & Bot Monitor: orchestrate the whole pipeline every 3 hours.

extract_new_accounts → check_account_status → snapshot_profiles → capture_posts
    → dbt_build (run + test) → verify_marts

Each extract step is incremental: new accounts continue from the last sampled hour, and status /
profile / post checks only target young accounts, so every run adds a new observation of each
account. Running often matters: once an account is taken down its posts disappear from the API,
so early behavior can only be captured while the account is still active.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

EXTRACT = "cd $AIRFLOW_HOME && python -m include.extract.bluesky_extract {step}"

default_args = {
    "owner": "yuanyuan",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _verify(**_):
    import sys
    sys.path.insert(0, "/usr/local/airflow")
    from include.extract.verify import verify

    summary = verify(max_staleness_hours=6)
    print("=" * 50)
    for key, value in summary.items():
        print(f"{key:>32}: {value}")
    print("=" * 50)
    return summary


with DAG(
    dag_id="bluesky_pipeline",
    description="Bluesky API → Snowflake RAW → dbt marts, every 3 hours",
    schedule="0 */3 * * *",
    start_date=datetime(2026, 12, 3),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["bluesky", "trust-safety", "dbt", "snowflake"],
) as dag:

    extract_new_accounts = BashOperator(
        task_id="extract_new_accounts", bash_command=EXTRACT.format(step="accounts"))

    check_account_status = BashOperator(
        task_id="check_account_status", bash_command=EXTRACT.format(step="status"))

    snapshot_profiles = BashOperator(
        task_id="snapshot_profiles", bash_command=EXTRACT.format(step="profiles"))

    capture_posts = BashOperator(
        task_id="capture_posts", bash_command=EXTRACT.format(step="posts"))

    dbt_build = BashOperator(
        task_id="dbt_build",  # dbt build = run every model + run every test, in DAG order
        bash_command="cd $AIRFLOW_HOME && bash include/scripts/run_dbt.sh build")

    verify_marts = PythonOperator(task_id="verify_marts", python_callable=_verify)

    (extract_new_accounts >> check_account_status >> snapshot_profiles
     >> capture_posts >> dbt_build >> verify_marts)
