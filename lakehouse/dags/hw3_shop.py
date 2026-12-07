from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")


@dag(
    dag_id="hw3_shop",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    catchup=True,
    max_active_runs=1,
)
def hw3_shop():
    @task(retries=1, retry_delay=timedelta(seconds=20))
    def staging():
        sql = (SQL_DIR / "staging.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task(retries=1, retry_delay=timedelta(seconds=20))
    def intermediate():
        sql = (SQL_DIR / "intermediate.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task(retries=1, retry_delay=timedelta(seconds=20))
    def facts():
        day = get_current_context()["ds"]
        sql = (SQL_DIR / "facts.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql.replace("{{ ds }}", day), split_statements=True)

    @task(retries=1, retry_delay=timedelta(seconds=20))
    def dimensions():
        sql = (SQL_DIR / "dimensions.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task(retries=1, retry_delay=timedelta(seconds=20))
    def check():
        day = get_current_context()["ds"]
        sql = (SQL_DIR / "check_day.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        violations = hook.get_records(sql.replace("{{ ds }}", day))
        if violations:
            raise RuntimeError(f"Ошибки проверки за {day} — {violations}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
