"""
Custom Operator: GlueDQOperator

Wraps a Glue job execution with integrated data quality validation.
After the job succeeds, it runs configurable SQL checks against Athena
and fails the task (and by extension the DAG) if any check fails.

Why a custom operator instead of chaining tasks?
  - Atomic unit: the DQ check is inseparable from the Glue job.
    If DQ fails, Airflow retries the entire Glue run — not just the check.
  - Reusable: plug into any DAG with a different set of dq_checks.
  - Testable: DQ logic is isolated in one class.

Usage:
    GlueDQOperator(
        task_id="run_silver_with_dq",
        job_name="logistics-dev-silver-transform",
        aws_conn_id="aws_default",
        glue_database="logistics_db",
        athena_output_location="s3://my-bucket/athena-dq/",
        dq_checks=[
            DQCheck(
                name="quarantine_rate",
                query="SELECT COUNT(*) FROM logistics_db.quarantine_silver "
                      "WHERE ingestion_date = DATE '{{ ds }}'",
                threshold=500,
                operator="<",
                description="Quarantined rows must be < 500 per day",
            ),
        ],
    )
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any

import boto3
from airflow.exceptions import AirflowException
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

log = logging.getLogger(__name__)


@dataclass
class DQCheck:
    """Single data quality rule evaluated after a Glue job."""

    name: str
    query: str  # SQL to run on Athena — must return a single numeric value
    threshold: float
    operator: str = "<"  # "<", "<=", ">", ">=", "==", "!="
    description: str = ""

    def evaluate(self, value: float) -> bool:
        ops = {
            "<": lambda v, t: v < t,
            "<=": lambda v, t: v <= t,
            ">": lambda v, t: v > t,
            ">=": lambda v, t: v >= t,
            "==": lambda v, t: v == t,
            "!=": lambda v, t: v != t,
        }
        fn = ops.get(self.operator)
        if fn is None:
            raise ValueError(f"Unknown operator: {self.operator}")
        return fn(value, self.threshold)


class GlueDQOperator(GlueJobOperator):
    """
    Runs a Glue ETL job and validates data quality via Athena SQL checks
    immediately after the job completes.

    Inherits all GlueJobOperator parameters.

    Additional parameters
    --------------------
    glue_database : str
        Glue Data Catalog database for Athena context.
    athena_output_location : str
        S3 path for Athena query result storage.
    dq_checks : list[DQCheck]
        List of DQ assertions to evaluate. All must pass.
    athena_poll_interval : int
        Seconds between Athena query status polls (default: 5).
    """

    template_fields = GlueJobOperator.template_fields  # keep parent templating

    def __init__(
        self,
        *,
        glue_database: str,
        athena_output_location: str,
        dq_checks: list[DQCheck] | None = None,
        athena_poll_interval: int = 5,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        self.glue_database = glue_database
        self.athena_output_location = athena_output_location
        self.dq_checks = dq_checks or []
        self.athena_poll_interval = athena_poll_interval

    def execute(self, context: dict) -> Any:
        # Step 1: run the Glue job (inherited logic)
        result = super().execute(context)
        log.info("Glue job completed. Running %d DQ checks...", len(self.dq_checks))

        # Step 2: evaluate each DQ check
        athena = boto3.client("athena")
        failures = []

        for check in self.dq_checks:
            value = self._run_athena_check(athena, check)
            passed = check.evaluate(value)

            log.info(
                "DQ Check [%s]: value=%.2f %s %.2f → %s",
                check.name,
                value,
                check.operator,
                check.threshold,
                "PASS" if passed else "FAIL",
            )
            if not passed:
                failures.append(
                    f"[{check.name}] {check.description or ''} "
                    f"— got {value:.2f}, expected {check.operator} {check.threshold}"
                )

        if failures:
            raise AirflowException(
                f"Data quality checks FAILED after Glue job '{self.job_name}':\n"
                + "\n".join(f"  • {f}" for f in failures)
            )

        log.info("All %d DQ checks passed.", len(self.dq_checks))
        return result

    def _run_athena_check(self, athena, check: DQCheck) -> float:
        """Execute a single Athena check query and return the scalar result."""
        resp = athena.start_query_execution(
            QueryString=check.query,
            QueryExecutionContext={"Database": self.glue_database},
            ResultConfiguration={"OutputLocation": self.athena_output_location},
        )
        qid = resp["QueryExecutionId"]

        for _ in range(120):  # max 10 min
            status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"][
                "Status"
            ]
            state = status["State"]
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(self.athena_poll_interval)

        if state != "SUCCEEDED":
            raise AirflowException(
                f"Athena check '{check.name}' {state}: {status.get('StateChangeReason', '')}"
            )

        rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
        if len(rows) < 2:
            raise AirflowException(
                f"DQ check '{check.name}' returned no results — query may be wrong."
            )

        raw = rows[1]["Data"][0].get("VarCharValue", "0") or "0"
        return float(raw)
