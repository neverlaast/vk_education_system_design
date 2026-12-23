from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="cinema_dwh",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=20)},
    tags=["dwh", "spark"],
) as dag:
    steps = ["snapshot", "prepare", "scd2", "marts", "validate", "publish"]
    previous = None
    for step in steps:
        task = BashOperator(
            task_id=step,
            bash_command=(
                f'python -m cinema.batch {step} --run-id "$CINEMA_RUN_ID" '
                '--start "$CINEMA_START" --end "$CINEMA_END" '
                '--snapshot-id "$CINEMA_SNAPSHOT"'
            ),
            env={
                "CINEMA_RUN_ID": "{{ run_id }}",
                "CINEMA_START": "{{ dag_run.conf.get('start', '2026-01-01T00:00:00Z') }}",
                "CINEMA_END": "{{ dag_run.conf.get('end', data_interval_end.in_timezone('UTC').start_of('day').isoformat()) }}",
                "CINEMA_SNAPSHOT": "{{ dag_run.conf.get('snapshot_id') or '' }}",
            },
            append_env=True,
            do_xcom_push=False,
        )
        if previous is not None:
            previous >> task
        previous = task
