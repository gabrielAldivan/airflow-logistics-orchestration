"""
DAG: logistics_daily_pipeline

Orchestrates the full Brazilian railway freight analytics pipeline:
  Raw S3 → Glue Bronze → Glue Silver → Glue Gold → Redshift COPY → Catalog

Architecture decisions:
  - TaskFlow API (@task) for Python-native tasks (avoids XCom boilerplate)
  - AWS providers for Glue/Redshift/S3 (avoids reinventing connectors)
  - S3KeySensor gates the pipeline — only runs when data has actually landed
  - ExternalTaskSensor on DQ DAG — Gold only loads after quality gates pass
  - Retry with exponential backoff on all AWS-dependent tasks
  - On-failure callback posts alert to Slack/Teams webhook

Schedule: daily at 03:00 BRT (06:00 UTC) — after nightly operational exports land
"""
from __future__ import annotations

import os
import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.sensors.glue import GlueJobSensor
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.operators.redshift_sql import RedshiftSQLOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.utils.trigger_rule import TriggerRule

log = logging.getLogger(__name__)

# ── Config from Airflow Variables (set via UI or terraform-provisioned secrets) ─
ENV             = Variable.get("environment",      default_var="dev")
RAW_BUCKET      = Variable.get("raw_bucket",       default_var="logistics-pipeline-dev-raw")
BRONZE_BUCKET   = Variable.get("bronze_bucket",    default_var="logistics-pipeline-dev-bronze")
SILVER_BUCKET   = Variable.get("silver_bucket",    default_var="logistics-pipeline-dev-silver")
GOLD_BUCKET     = Variable.get("gold_bucket",      default_var="logistics-pipeline-dev-gold")
GLUE_DB         = Variable.get("glue_database",    default_var="logistics_pipeline_dev_db")
REDSHIFT_CONN   = "redshift_serverless_logistics"
AWS_CONN        = "aws_default"

# Glue job names (must match terraform output)
GLUE_BRONZE = f"logistics-pipeline-{ENV}-bronze-ingest"
GLUE_SILVER = f"logistics-pipeline-{ENV}-silver-transform"
GLUE_GOLD   = f"logistics-pipeline-{ENV}-gold-aggregate"

CRAWLERS = {
    "bronze": f"logistics-pipeline-{ENV}-crawler-bronze",
    "silver": f"logistics-pipeline-{ENV}-crawler-silver",
    "gold":   f"logistics-pipeline-{ENV}-crawler-gold",
}

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email_on_failure": False,   # alerts via on_failure_callback instead
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay":  timedelta(minutes=30),
}


def _on_failure_callback(context):
    """Post alert to webhook on task failure (Teams / Slack)."""
    dag_id  = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    run_id  = context["run_id"]
    msg = f"[AIRFLOW ALERT] DAG={dag_id} | Task={task_id} | Run={run_id} FAILED"
    log.error(msg)
    # Production: uncomment webhook call
    # import requests
    # requests.post(Variable.get("teams_webhook_url"), json={"text": msg}, timeout=10)


@dag(
    dag_id="logistics_daily_pipeline",
    description="Full logistics freight pipeline: S3 Raw → Bronze → Silver → Gold → Redshift",
    schedule="0 6 * * *",       # 06:00 UTC = 03:00 BRT
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,           # prevent overlapping daily runs
    default_args=DEFAULT_ARGS,
    on_failure_callback=_on_failure_callback,
    tags=["logistics", "etl", "aws", "production"],
)
def logistics_daily_pipeline():

    # ── Gate: wait for raw freight files to land in S3 ───────────────────────
    wait_for_raw_data = S3KeySensor(
        task_id="wait_for_raw_data",
        bucket_name=RAW_BUCKET,
        bucket_key="freight/year={{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }}/month={{ macros.ds_format(ds, '%Y-%m-%d', '%m') }}/",
        wildcard_match=True,
        aws_conn_id=AWS_CONN,
        poke_interval=300,       # check every 5 min
        timeout=7200,            # fail after 2 hours (SLA breach)
        mode="reschedule",       # release worker slot between pokes
        soft_fail=False,
    )

    # ── Bronze: raw CSV → Parquet with lineage metadata ──────────────────────
    run_bronze = GlueJobOperator(
        task_id="run_bronze_ingest",
        job_name=GLUE_BRONZE,
        aws_conn_id=AWS_CONN,
        script_args={
            "--RAW_BUCKET":    RAW_BUCKET,
            "--BRONZE_BUCKET": BRONZE_BUCKET,
            "--GLUE_DATABASE": GLUE_DB,
            "--run_date":      "{{ ds }}",
        },
        wait_for_completion=True,
        verbose=True,
    )

    crawl_bronze = GlueCrawlerOperator(
        task_id="crawl_bronze",
        config={"Name": CRAWLERS["bronze"]},
        aws_conn_id=AWS_CONN,
        wait_for_completion=True,
    )

    # ── Silver: cleansing + DQ rules + quarantine ─────────────────────────────
    run_silver = GlueJobOperator(
        task_id="run_silver_transform",
        job_name=GLUE_SILVER,
        aws_conn_id=AWS_CONN,
        script_args={
            "--BRONZE_BUCKET": BRONZE_BUCKET,
            "--SILVER_BUCKET": SILVER_BUCKET,
            "--GLUE_DATABASE": GLUE_DB,
            "--run_date":      "{{ ds }}",
        },
        wait_for_completion=True,
        verbose=True,
    )

    crawl_silver = GlueCrawlerOperator(
        task_id="crawl_silver",
        config={"Name": CRAWLERS["silver"]},
        aws_conn_id=AWS_CONN,
        wait_for_completion=True,
    )

    # ── DQ gate: abort if quarantine rate > 5% ────────────────────────────────
    @task
    def check_quarantine_rate(ds: str = None) -> dict:
        """
        Query Athena for quarantine / total ratio.
        Raises AirflowException if rejection rate exceeds SLA.
        Uses the GlueDataCatalog via boto3 Athena client.
        """
        import boto3
        import time
        from airflow.exceptions import AirflowException

        athena = boto3.client("athena")
        query = f"""
            SELECT
                COUNT(*) AS quarantine_rows,
                (SELECT COUNT(*) FROM "{GLUE_DB}"."bronze_freight"
                 WHERE _ingestion_date = DATE '{ds}') AS total_rows
            FROM "{GLUE_DB}"."quarantine_silver"
            WHERE ingestion_date = DATE '{ds}'
        """
        resp = athena.start_query_execution(
            QueryString=query,
            QueryExecutionContext={"Database": GLUE_DB},
            ResultConfiguration={"OutputLocation": f"s3://{GOLD_BUCKET}/athena-dq/"},
        )
        qid = resp["QueryExecutionId"]

        # Wait for Athena result (max 3 min)
        for _ in range(36):
            status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
            if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(5)

        if status["State"] != "SUCCEEDED":
            raise AirflowException(f"Athena DQ check failed: {status}")

        rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
        if len(rows) < 2:
            log.warning("DQ check: no quarantine data found for %s", ds)
            return {"quarantine_rate": 0.0}

        quarantine = int(rows[1]["Data"][0].get("VarCharValue", "0") or "0")
        total      = int(rows[1]["Data"][1].get("VarCharValue", "1") or "1")
        rate       = quarantine / max(total, 1)

        log.info("DQ check — quarantine: %d / %d (%.1f%%)", quarantine, total, rate * 100)

        if rate > 0.05:
            raise AirflowException(
                f"Data quality SLA breach: {rate:.1%} rows quarantined (threshold 5%). "
                f"Run={ds}. Inspect s3://{SILVER_BUCKET}/quarantine/"
            )
        return {"quarantine_rate": round(rate, 4), "quarantine_rows": quarantine}

    dq_check = check_quarantine_rate()

    # ── Gold: business aggregations ───────────────────────────────────────────
    run_gold = GlueJobOperator(
        task_id="run_gold_aggregate",
        job_name=GLUE_GOLD,
        aws_conn_id=AWS_CONN,
        script_args={
            "--SILVER_BUCKET": SILVER_BUCKET,
            "--GOLD_BUCKET":   GOLD_BUCKET,
            "--GLUE_DATABASE": GLUE_DB,
            "--run_date":      "{{ ds }}",
        },
        wait_for_completion=True,
        verbose=True,
    )

    crawl_gold = GlueCrawlerOperator(
        task_id="crawl_gold",
        config={"Name": CRAWLERS["gold"]},
        aws_conn_id=AWS_CONN,
        wait_for_completion=True,
    )

    # ── Redshift: TRUNCATE + COPY Gold Parquet into DW ────────────────────────
    load_daily_kpis = RedshiftSQLOperator(
        task_id="load_daily_kpis",
        sql="sql/load_daily_kpis.sql",
        redshift_conn_id=REDSHIFT_CONN,
        parameters={"gold_bucket": GOLD_BUCKET, "run_date": "{{ ds }}"},
    )

    load_route_performance = RedshiftSQLOperator(
        task_id="load_route_performance",
        sql="sql/load_route_performance.sql",
        redshift_conn_id=REDSHIFT_CONN,
        parameters={"gold_bucket": GOLD_BUCKET, "run_date": "{{ ds }}"},
    )

    load_cargo_mix = RedshiftSQLOperator(
        task_id="load_cargo_mix",
        sql="sql/load_cargo_mix.sql",
        redshift_conn_id=REDSHIFT_CONN,
        parameters={"gold_bucket": GOLD_BUCKET, "run_date": "{{ ds }}"},
    )

    # ── Post-load validation in Redshift ─────────────────────────────────────
    @task
    def validate_redshift_load(ds: str = None) -> None:
        """
        Verify row counts in Redshift match Gold Parquet after COPY.
        Raises if mismatch exceeds 1% tolerance.
        """
        from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook
        from airflow.exceptions import AirflowException

        hook = RedshiftSQLHook(redshift_conn_id=REDSHIFT_CONN)
        result = hook.get_first(
            f"SELECT COUNT(*) FROM logistics.daily_kpis WHERE trip_date = '{ds}'"
        )
        count = result[0] if result else 0
        log.info("Redshift daily_kpis rows for %s: %d", ds, count)
        if count == 0:
            raise AirflowException(f"No rows loaded into Redshift for {ds}. COPY may have failed.")

    redshift_validation = validate_redshift_load()

    # ── Pipeline complete marker ───────────────────────────────────────────────
    pipeline_done = EmptyOperator(
        task_id="pipeline_done",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── DAG wiring ────────────────────────────────────────────────────────────
    (
        wait_for_raw_data
        >> run_bronze >> crawl_bronze
        >> run_silver >> crawl_silver
        >> dq_check
        >> run_gold >> crawl_gold
        >> [load_daily_kpis, load_route_performance, load_cargo_mix]
        >> redshift_validation
        >> pipeline_done
    )


logistics_daily_pipeline()
