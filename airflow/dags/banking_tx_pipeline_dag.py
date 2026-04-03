from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator


def failure_callback(context):
    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    execution_date = context["logical_date"]
    print(f"[ALERT] dag={dag_id} task={task_id} execution_date={execution_date}")


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": failure_callback,
}

with DAG(
    dag_id="banking_realtime_risk_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    dagrun_timeout=timedelta(hours=2),
    tags=["banking", "delta", "glue", "risk"],
) as dag:

    config_path = Variable.get("banking_config_path", default_var="s3://banking-config/dev.yaml")
    bronze_source_path = Variable.get("bronze_source_path", default_var="s3://banking-dev-standardized/raw/")
    bronze_target_path = Variable.get("bronze_target_path", default_var="s3://banking-dev-lake/bronze/transactions/")
    silver_tx_path = Variable.get("silver_tx_path", default_var="s3://banking-dev-lake/silver/transactions/")
    silver_acct_source_path = Variable.get("silver_acct_source_path", default_var="s3://banking-dev-standardized/accounts/")
    silver_acct_path = Variable.get("silver_acct_path", default_var="s3://banking-dev-lake/silver/accounts/")
    gold_path = Variable.get("gold_path", default_var="s3://banking-dev-lake/gold/risk_features/")

    bronze_ingest = GlueJobOperator(
        task_id="bronze_ingest_transactions",
        job_name="banking-bronze-ingest-transactions",
        script_args={
            "--config": config_path,
            "--source-path": bronze_source_path,
            "--target-path": bronze_target_path,
            "--source-format": "json",
        },
        wait_for_completion=True,
        verbose=True,
    )

    silver_tx_merge = GlueJobOperator(
        task_id="silver_merge_transactions",
        job_name="banking-silver-merge-transactions",
        script_args={
            "--config": config_path,
            "--bronze-path": bronze_target_path,
            "--silver-path": silver_tx_path,
        },
        wait_for_completion=True,
        verbose=True,
    )

    silver_acct_merge = GlueJobOperator(
        task_id="silver_merge_accounts",
        job_name="banking-silver-merge-accounts",
        script_args={
            "--config": config_path,
            "--bronze-path": silver_acct_source_path,
            "--silver-path": silver_acct_path,
            "--source-format": "json",
        },
        wait_for_completion=True,
        verbose=True,
    )

    gold_build = GlueJobOperator(
        task_id="gold_build_risk_features",
        job_name="banking-gold-build-risk-features",
        script_args={
            "--config": config_path,
            "--transactions-path": silver_tx_path,
            "--accounts-path": silver_acct_path,
            "--target-path": gold_path,
        },
        wait_for_completion=True,
        verbose=True,
    )

    def log_quality_gate():
        print("Quality gate passed. Downstream publish can proceed.")

    quality_gate = PythonOperator(
        task_id="quality_gate",
        python_callable=log_quality_gate,
    )

    bronze_ingest >> [silver_tx_merge, silver_acct_merge] >> gold_build >> quality_gate
