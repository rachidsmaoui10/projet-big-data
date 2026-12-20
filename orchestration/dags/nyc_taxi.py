"""Orchestrer les imports mensuels TLC et contrôler leur publication."""

from datetime import timedelta
import os
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param
from airflow.timetables.interval import CronDataIntervalTimetable


ROOT = Path(os.environ.get(
    "NYC_PROJECT_ROOT", str(Path(__file__).resolve().parents[2])
)).resolve()

# La marge de trois mois calendaires laisse passer le délai de publication.
# En mode manuel, exiger un mois explicite (pas de date implicite).
MONTH = (
    "{{ params.month or "
    "(data_interval_end.subtract(months=3).format('YYYY-MM') "
    "if dag_run.run_type == 'scheduled' and data_interval_end else '') }}"
)


with DAG(
    dag_id="nyc_taxi_monthly",
    description="Collecte TLC, intégration Spark et contrôle OLAP",
    schedule=CronDataIntervalTimetable("0 6 15 * *", timezone="UTC"),
    start_date=pendulum.datetime(2025, 3, 15, 6, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    params={
        "month": Param(
            None, type=["null", "string"],
            pattern=r"^[0-9]{4}-(0[1-9]|1[0-2])$",
            description="Mois source YYYY-MM pour un lancement manuel.",
        ),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(hours=2),
    },
    tags=["tlc", "spark", "postgresql", "rustfs"],
) as dag:
    common = {
        "cwd": str(ROOT),
        "append_env": True,
        "skip_on_exit_code": None,
        "do_xcom_push": False,
    }
    reference = BashOperator(
        task_id="download_zones",
        bash_command='bash scripts/orchestrate_month.sh zones "$NYC_MONTH"',
        env={"NYC_MONTH": MONTH},
        **common,
    )
    collect = BashOperator(
        task_id="direct_month",
        bash_command='bash scripts/orchestrate_month.sh direct "$NYC_MONTH"',
        env={"NYC_MONTH": MONTH},
        **common,
    )
    integrate = BashOperator(
        task_id="spark_run",
        bash_command='bash scripts/orchestrate_month.sh spark "$NYC_MONTH"',
        env={"NYC_MONTH": MONTH},
        **{**common, "do_xcom_push": True},
    )
    verify = BashOperator(
        task_id="verify_olap_publication",
        bash_command=(
            'bash scripts/orchestrate_month.sh verify "$NYC_MONTH" '
            '"$NYC_ETL_RUN_ID"'
        ),
        env={
            "NYC_MONTH": MONTH,
            "NYC_ETL_RUN_ID": "{{ ti.xcom_pull(task_ids='spark_run') }}",
        },
        **common,
    )

    reference >> collect >> integrate >> verify
