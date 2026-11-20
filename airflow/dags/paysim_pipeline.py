from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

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
        params={
        "backfill_start": Param(
            "", type="string",
            description="Backfill start, whole hour, inclusive, e.g. 2026-01-02 00:00:00. Leave blank for a normal run.",
        ),
        "backfill_end": Param(
            "", type="string",
            description="Backfill end, whole hour, exclusive, e.g. 2026-01-03 00:00:00.",
        ),
    },
) as dag:

    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command=f"{DBT} source freshness {DBT_ARGS} --target sa_audit || true",
    )

    dbt_build_shadow = BashOperator(
        task_id="dbt_build_shadow",
        bash_command=(
            f"{DBT} build {DBT_ARGS} --target sa_audit"
            "{% if params.backfill_start %}"
            " --vars '{\"backfill_start\": \"{{ params.backfill_start }}\", "
            "\"backfill_end\": \"{{ params.backfill_end }}\"}'"
            "{% endif %}"
        ),
    )

    promote_marts = BashOperator(
        task_id="promote_marts",
        bash_command=(
            f"{DBT} run-operation promote_from_shadow {DBT_ARGS} --target sa "
            f"--args '{{models: {MARTS}}}'"
        ),

    )
    source_freshness >> dbt_build_shadow >> promote_marts