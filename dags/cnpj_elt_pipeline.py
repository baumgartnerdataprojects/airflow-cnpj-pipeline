from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

from include.operators.receita_federal_extract import extract_latest_dump
from plugins.sensors.receita_federal_sensor import ReceitaFederalDumpAvailableSensor

DBT_PROJECT_DIR = "/opt/airflow/include/dbt_cnpj_snowflake"
DBT_PROFILES_DIR = "/opt/airflow/include/dbt_cnpj_snowflake"

default_args = {
    "owner": "gabriel.baumgartner",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
}


@dag(
    dag_id="cnpj_elt_pipeline",
    description="Extracts the monthly Receita Federal CNPJ dump, stages it in Snowflake, and runs the dbt transformation layer.",
    schedule="0 6 5 * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    default_args=default_args,
    tags=["cnpj", "dbt", "snowflake"],
)
def cnpj_elt_pipeline():

    check_dump_available = ReceitaFederalDumpAvailableSensor(
        task_id="check_dump_available",
        reference_month="{{ ds[:7] }}",
        poke_interval=60 * 30,
        timeout=60 * 60 * 24,
        mode="reschedule",
    )

    @task
    def extract_and_stage(reference_month: str) -> str:
        """Downloads the monthly CNPJ dump, ready to be picked up by the Snowflake stage."""
        return extract_latest_dump(reference_month=reference_month)

    load_to_raw = BashOperator(
        task_id="load_to_raw",
        bash_command=(
            "snowsql -c cnpj_analytics "
            "-f /opt/airflow/include/sql/copy_into_raw.sql "
            "-D reference_month={{ ds[:7] }}"
        ),
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=f"dbt seed --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}",
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"dbt snapshot --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}",
    )

    extracted = extract_and_stage(reference_month="{{ ds[:7] }}")

    check_dump_available >> extracted >> load_to_raw >> dbt_seed >> dbt_run >> dbt_test >> dbt_snapshot


cnpj_elt_pipeline()
