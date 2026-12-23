import os
import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

JOBS_DIR = "/opt/airflow/jobs"
DATASET = os.environ.get("HW23_DATASET", "demo")


def _run_job(script: str, context, extra_args=()):
    ti = context["ti"]
    cmd = [
        sys.executable, f"{JOBS_DIR}/{script}",
        "--dag-id", ti.dag_id,
        "--run-id", context["run_id"],
        "--task-id", ti.task_id,
        "--data-interval-start", context["data_interval_start"].in_timezone("UTC").isoformat(),
        "--data-interval-end", context["data_interval_end"].in_timezone("UTC").isoformat(),
        "--dataset", DATASET,
        *extra_args,
    ]
    print("Команда:", " ".join(cmd), flush=True)
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    result_path = None
    for line in proc.stdout:
        print(line, end="", flush=True)
        if line.startswith("RESULT_PATH="):
            result_path = line.strip().split("=", 1)[1]
    if proc.wait() != 0:
        raise RuntimeError(f"{script} завершился с кодом {proc.returncode}")
    return result_path  # XCom


@dag(
    dag_id="hw23_scd2_campaign_recipients",
    description="hw23",
    timetable=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),  # в 00:00 UTC каждый день
    start_date=pendulum.datetime(2026, 1, 23, tz="UTC"),
    end_date=pendulum.datetime(2026, 1, 25, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "student",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["hw23", "spark", "scd2"],
)
def hw23_scd2_campaign_recipients():

    @task(task_id="build_user_scd2")
    def build_user_scd2(**context) -> str:
        return _run_job("build_user_scd2.py", context)

    @task(task_id="build_campaign_recipients")
    def build_campaign_recipients(scd2_path: str, **context) -> str:
        return _run_job("build_campaign_recipients.py", context, ["--scd2-path", scd2_path])

    # build_user_scd2 >> build_campaign_recipients
    build_campaign_recipients(build_user_scd2())


hw23_scd2_campaign_recipients()
