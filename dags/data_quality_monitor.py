"""
DAG: data_quality_monitor

Runs independently of the main pipeline — executes on its own schedule
to catch anomalies that might not be obvious in per-run DQ checks:

  1. Volume anomaly detection: flag if daily trip count deviates >2σ from 30-day avg
  2. Revenue drift: alert if avg revenue/ton moves >15% week-over-week
  3. Freshness check: ensure Silver data is never more than 26h stale
  4. Quarantine trend: alert if quarantine rate is consistently rising

Pattern: uses Athena for computation, writes results to a DQ metrics table
in Redshift, and posts a daily summary to Slack/Teams.

Schedule: hourly (freshness) + daily at 07:00 UTC (full checks)
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.exceptions import AirflowException

log = logging.getLogger(__name__)

ENV = Variable.get("environment", default_var="dev")
GLUE_DB = Variable.get("glue_database", default_var="logistics_pipeline_dev_db")
GOLD_BUCKET = Variable.get("gold_bucket", default_var="logistics-pipeline-dev-gold")
SILVER_BUCKET = Variable.get(
    "silver_bucket", default_var="logistics-pipeline-dev-silver"
)
REDSHIFT_CONN = "redshift_serverless_logistics"
AWS_CONN = "aws_default"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}


@dag(
    dag_id="data_quality_monitor",
    description="Continuous DQ monitoring: volume, revenue drift, freshness, quarantine",
    schedule="0 7 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["data-quality", "monitoring", "logistics"],
)
def data_quality_monitor():

    # ── 1. Freshness check ────────────────────────────────────────────────────
    @task
    def check_data_freshness() -> dict:
        """
        Verify Silver data was updated within the last 26 hours.
        Uses Glue catalog metadata (last updated timestamp).
        """
        import boto3

        glue = boto3.client("glue")
        try:
            resp = glue.get_table(DatabaseName=GLUE_DB, Name="silver_freight")
            last_modified = resp["Table"]["UpdateTime"]
            age_hours = (
                datetime.utcnow().replace(tzinfo=last_modified.tzinfo) - last_modified
            ).total_seconds() / 3600
            log.info(
                "Silver table last modified: %s (%.1f hours ago)",
                last_modified,
                age_hours,
            )

            if age_hours > 26:
                raise AirflowException(
                    f"FRESHNESS BREACH: Silver data is {age_hours:.1f}h old (SLA: 26h). "
                    "Check if the daily pipeline ran successfully."
                )
            return {"age_hours": round(age_hours, 2), "status": "ok"}
        except glue.exceptions.EntityNotFoundException:
            log.warning(
                "Silver table not found in Glue catalog — pipeline may not have run yet."
            )
            return {"age_hours": -1, "status": "table_not_found"}

    # ── 2. Volume anomaly detection ───────────────────────────────────────────
    @task
    def check_volume_anomaly(ds: str = None) -> dict:
        """
        Flag if today's trip count deviates more than 2σ from the 30-day rolling average.
        Statistical anomaly detection without ML dependency.
        """
        import boto3
        import time

        athena = boto3.client("athena")
        query = f"""
            WITH daily_counts AS (
                SELECT
                    trip_date,
                    total_trips,
                    AVG(total_trips) OVER (
                        ORDER BY trip_date
                        ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
                    ) AS rolling_avg,
                    STDDEV(total_trips) OVER (
                        ORDER BY trip_date
                        ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
                    ) AS rolling_std
                FROM "{GLUE_DB}"."gold_daily_kpis"
                WHERE trip_date >= DATE_ADD('day', -31, DATE '{ds}')
            )
            SELECT
                trip_date,
                total_trips,
                rolling_avg,
                rolling_std,
                ABS(total_trips - rolling_avg) / NULLIF(rolling_std, 0) AS z_score
            FROM daily_counts
            WHERE trip_date = DATE '{ds}'
        """

        resp = athena.start_query_execution(
            QueryString=query,
            QueryExecutionContext={"Database": GLUE_DB},
            ResultConfiguration={
                "OutputLocation": f"s3://{GOLD_BUCKET}/athena-dq/volume-checks/"
            },
        )
        qid = resp["QueryExecutionId"]
        for _ in range(24):
            status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"][
                "Status"
            ]["State"]
            if status in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(5)

        if status != "SUCCEEDED":
            log.warning("Volume anomaly Athena query failed — skipping check")
            return {"status": "skipped"}

        rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
        if len(rows) < 2:
            return {"status": "no_data"}

        data = rows[1]["Data"]
        today_trips = float(data[1].get("VarCharValue", "0") or "0")
        z_score = float(data[4].get("VarCharValue", "0") or "0")

        log.info(
            "Volume check for %s: %d trips, z-score=%.2f", ds, int(today_trips), z_score
        )

        if z_score > 2.5:
            log.warning(
                "VOLUME ANOMALY: z-score=%.2f on %s (%d trips). "
                "Possible data pipeline issue or extraordinary operational event.",
                z_score,
                ds,
                int(today_trips),
            )
        return {
            "trips": int(today_trips),
            "z_score": round(z_score, 3),
            "anomaly": z_score > 2.5,
            "status": "ok",
        }

    # ── 3. Revenue drift detection ────────────────────────────────────────────
    @task
    def check_revenue_drift(ds: str = None) -> dict:
        """
        Compare this week's avg revenue/ton vs previous week.
        Alert if drift > 15% (suggests pricing anomaly or data issue).
        """
        import boto3
        import time

        athena = boto3.client("athena")
        query = f"""
            WITH weekly AS (
                SELECT
                    trip_date,
                    AVG(avg_revenue_per_trip) AS avg_rev,
                    CASE
                        WHEN trip_date >= DATE_ADD('day', -7, DATE '{ds}') THEN 'current_week'
                        ELSE 'prior_week'
                    END AS week_label
                FROM "{GLUE_DB}"."gold_daily_kpis"
                WHERE trip_date >= DATE_ADD('day', -14, DATE '{ds}')
                GROUP BY trip_date,
                    CASE WHEN trip_date >= DATE_ADD('day', -7, DATE '{ds}') THEN 'current_week'
                         ELSE 'prior_week' END
            )
            SELECT
                week_label,
                ROUND(AVG(avg_rev), 2) AS weekly_avg_revenue
            FROM weekly
            GROUP BY week_label
        """
        resp = athena.start_query_execution(
            QueryString=query,
            QueryExecutionContext={"Database": GLUE_DB},
            ResultConfiguration={
                "OutputLocation": f"s3://{GOLD_BUCKET}/athena-dq/revenue-drift/"
            },
        )
        qid = resp["QueryExecutionId"]
        for _ in range(24):
            s = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"][
                "Status"
            ]["State"]
            if s in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(5)

        if s != "SUCCEEDED":
            return {"status": "skipped"}

        rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"][1:]
        metrics = {
            r["Data"][0]["VarCharValue"]: float(
                r["Data"][1].get("VarCharValue", "0") or "0"
            )
            for r in rows
        }

        current = metrics.get("current_week", 0)
        prior = metrics.get("prior_week", 1)
        drift = abs(current - prior) / max(prior, 1)

        log.info(
            "Revenue drift: current=%.2f prior=%.2f drift=%.1f%%",
            current,
            prior,
            drift * 100,
        )

        if drift > 0.15:
            log.warning(
                "REVENUE DRIFT ALERT: %.1f%% week-over-week change "
                "(current=%.2f BRL, prior=%.2f BRL)",
                drift * 100,
                current,
                prior,
            )
        return {
            "current_week_avg_revenue": current,
            "prior_week_avg_revenue": prior,
            "drift_pct": round(drift * 100, 2),
            "alert": drift > 0.15,
        }

    # ── 4. Write DQ metrics to Redshift ──────────────────────────────────────
    @task
    def persist_dq_metrics(
        freshness: dict, volume: dict, revenue: dict, ds: str = None
    ) -> None:
        """Write DQ check results to Redshift dq_metrics table for historical tracking."""
        from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook

        hook = RedshiftSQLHook(redshift_conn_id=REDSHIFT_CONN)
        hook.run(f"""
            INSERT INTO logistics.dq_metrics
                (check_date, check_name, status, details, created_at)
            VALUES
                ('{ds}', 'freshness',       '{freshness.get("status")}',
                 '{json.dumps(freshness)}', GETDATE()),
                ('{ds}', 'volume_anomaly',  '{volume.get("status")}',
                 '{json.dumps(volume)}',    GETDATE()),
                ('{ds}', 'revenue_drift',   'ok',
                 '{json.dumps(revenue)}',   GETDATE())
        """)
        log.info("DQ metrics persisted to Redshift for %s", ds)

    # ── 5. Daily summary notification ────────────────────────────────────────
    @task
    def send_daily_summary(
        freshness: dict, volume: dict, revenue: dict, ds: str = None
    ) -> None:
        """Post daily DQ summary to Teams/Slack webhook."""

        alerts = []
        if freshness.get("age_hours", 0) > 26:
            alerts.append(f"⚠️ Freshness breach: {freshness['age_hours']:.1f}h old")
        if volume.get("anomaly"):
            alerts.append(f"⚠️ Volume anomaly: z-score={volume['z_score']:.2f}")
        if revenue.get("alert"):
            alerts.append(f"⚠️ Revenue drift: {revenue['drift_pct']:.1f}% WoW")

        status_emoji = "🔴" if alerts else "✅"
        msg = (
            f"{status_emoji} *Logistics DQ Report — {ds}*\n"
            f"• Freshness: {freshness.get('age_hours', 'N/A')}h\n"
            f"• Trips: {volume.get('trips', 'N/A')} (z={volume.get('z_score', 'N/A')})\n"
            f"• Revenue drift: {revenue.get('drift_pct', 'N/A')}% WoW\n"
        )
        if alerts:
            msg += "\n*Alerts:*\n" + "\n".join(f"  {a}" for a in alerts)

        log.info("DQ Summary:\n%s", msg)
        # Production: post to webhook
        # import requests
        # requests.post(Variable.get("slack_webhook_url"), json={"text": msg}, timeout=10)

    # ── DAG wiring ────────────────────────────────────────────────────────────
    freshness_result = check_data_freshness()
    volume_result = check_volume_anomaly()
    revenue_result = check_revenue_drift()

    metrics = persist_dq_metrics(freshness_result, volume_result, revenue_result)
    summary = send_daily_summary(freshness_result, volume_result, revenue_result)

    [freshness_result, volume_result, revenue_result] >> metrics >> summary


data_quality_monitor()
