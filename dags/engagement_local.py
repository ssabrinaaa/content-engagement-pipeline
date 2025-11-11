from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    "engagement_local",
    start_date=datetime(2025, 1, 1),
    schedule_interval="0 * * * *",   # hourly
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["engagement","mvp"],
) as dag:

    produce = BashOperator(
        task_id="produce",
        bash_command="python /opt/airflow/producer.py",
        env={"KAFKA_BOOTSTRAP": "redpanda:9092", "EVENTS": "200"},
    )

    land = BashOperator(
        task_id="land_raw",
        bash_command="python /opt/airflow/land_raw.py",
        env={"KAFKA_BOOTSTRAP": "redpanda:9092", "RAW_ROOT": "/opt/airflow/data/raw"},
    )

    spark = BashOperator(
        task_id="spark_clean",
        bash_command="python /opt/airflow/spark_clean.py",
        env={
            "RAW_ROOT": "/opt/airflow/data/raw",
            "PARQ_OUT": "/opt/airflow/data/silver/cleaned_parquet",
            "DUCKDB_PATH": "/opt/airflow/data/warehouse.duckdb",
            "EXPORTS_DIR": "/opt/airflow/exports",
        },
    )

    # tiny data-quality check in DuckDB
    dq = BashOperator(
        task_id="dq_rowcount_today",
        bash_command=(
            'python - << "PY"\n'
            'import duckdb, datetime as dt\n'
            "con = duckdb.connect('/opt/airflow/data/warehouse.duckdb')\n"
            "rc = con.execute(\"SELECT COUNT(*) FROM gold.fact_engagement WHERE event_date=CURRENT_DATE\").fetchone()[0]\n"
            "print('rowcount_today=', rc)\n"
            "assert rc > 0, 'No rows for today'\n"
            "PY\n"
        ),
    )

    # optional: raw retention (keep 7 days)
    cleanup = BashOperator(
        task_id="cleanup_raw_older_than_7d",
        bash_command="find /opt/airflow/data/raw -type f -mtime +7 -delete || true",
    )

    produce >> land >> spark >> dq >> cleanup
