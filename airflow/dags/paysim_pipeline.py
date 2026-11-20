from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

DBT = "/opt/dbt-venv/bin/dbt"
PROJECT_DIR = "/opt/repo/paysim_dbt"
DBT_ARGS = f"--project-dir {PROJECT_DIR} --profiles-dir {PROJECT_DIR}"
MARTS = "[dim_accounts, fct_transactions, fct_fraud_alerts, rule_performance]"

default_args = {
    "owner": "richard.wale-awe",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="paysim_fraud_pipeline",
    schedule="30 * * * *",
    start_date=datetime(2026, 10,1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["paysim", "dbt", "fraud"],
) as dag:

    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command=f"{DBT} source freshness {DBT_ARGS} --target sa_audit || true",
    )

    dbt_build_shadow = BashOperator(
        task_id="dbt_build_shadow",
        bash_command=f"{DBT} build {DBT_ARGS} --target sa_audit",
    )

    promote_marts = BashOperator(
        task_id="promote_marts",
        bash_command=(
            f"{DBT} run-operation promote_from_shadow {DBT_ARGS} --target sa "
            f"--args '{{models: {MARTS}}}'"
        ),

    )
    source_freshness >> dbt_build_shadow >> promote_marts