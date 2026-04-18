"""
Custom Hook: RedshiftServerlessHook

Extends the base Airflow Redshift hook to support Redshift Serverless
(namespace/workgroup API) alongside the standard JDBC connection.

Why a custom hook?
  - The built-in RedshiftSQLHook targets provisioned clusters (cluster_identifier).
  - Redshift Serverless uses a different endpoint format and the Data API.
  - This hook abstracts both execution modes (JDBC and Data API) behind one interface,
    letting operators switch without code changes.

Usage in DAG:
    hook = RedshiftServerlessHook(conn_id="redshift_serverless_logistics")
    rows = hook.get_records("SELECT COUNT(*) FROM logistics.daily_kpis")
    hook.run("INSERT INTO ...")
"""
from __future__ import annotations

import logging
import time
from typing import Any

from airflow.hooks.base import BaseHook
from airflow.models import Connection

log = logging.getLogger(__name__)


class RedshiftServerlessHook(BaseHook):
    """
    Hook for AWS Redshift Serverless using the Data API (boto3).

    Connection configuration (set via Airflow UI / environment):
      Conn type : Amazon Redshift
      Host      : <workgroup-name>.<account-id>.<region>.redshift-serverless.amazonaws.com
      Schema    : logistics
      Extra     : {"workgroup_name": "logistics-pipeline-dev-wg",
                   "database": "logistics_dw",
                   "region": "us-east-1"}
    """

    conn_name_attr = "redshift_conn_id"
    default_conn_name = "redshift_serverless_default"
    conn_type = "redshift"
    hook_name = "Redshift Serverless (Data API)"

    def __init__(self, redshift_conn_id: str = default_conn_name):
        super().__init__()
        self.redshift_conn_id = redshift_conn_id
        self._client = None

    @property
    def _conn(self) -> Connection:
        return self.get_connection(self.redshift_conn_id)

    def _get_client(self):
        if self._client is None:
            import boto3
            extra = self._conn.extra_dejson
            self._client = boto3.client(
                "redshift-data",
                region_name=extra.get("region", "us-east-1"),
            )
        return self._client

    def _get_workgroup(self) -> str:
        extra = self._conn.extra_dejson
        wg = extra.get("workgroup_name")
        if not wg:
            raise ValueError(
                "Connection extra must contain 'workgroup_name' for Redshift Serverless."
            )
        return wg

    def _get_database(self) -> str:
        return self._conn.schema or self._conn.extra_dejson.get("database", "logistics_dw")

    def _execute_statement(self, sql: str, parameters: dict | None = None) -> str:
        """Submit a SQL statement to the Data API and return execution ID."""
        client = self._get_client()
        kwargs: dict[str, Any] = {
            "WorkgroupName": self._get_workgroup(),
            "Database":      self._get_database(),
            "Sql":           sql,
        }
        if parameters:
            kwargs["Parameters"] = [
                {"name": k, "value": str(v)} for k, v in parameters.items()
            ]
        resp = client.execute_statement(**kwargs)
        return resp["Id"]

    def _wait_for_completion(self, statement_id: str, poll_interval: int = 3) -> dict:
        """Poll the Data API until the statement finishes."""
        client = self._get_client()
        while True:
            status = client.describe_statement(Id=statement_id)
            state  = status["Status"]
            if state in ("FINISHED", "FAILED", "ABORTED"):
                break
            log.debug("Statement %s status: %s", statement_id, state)
            time.sleep(poll_interval)

        if state != "FINISHED":
            error = status.get("Error", "Unknown error")
            raise RuntimeError(
                f"Redshift Data API statement {statement_id} {state}: {error}"
            )
        return status

    def run(self, sql: str, parameters: dict | None = None) -> None:
        """Execute a SQL statement and wait for completion."""
        stmt_id = self._execute_statement(sql, parameters)
        log.info("Executing statement %s: %.100s...", stmt_id, sql.strip())
        self._wait_for_completion(stmt_id)
        log.info("Statement %s completed successfully.", stmt_id)

    def get_records(self, sql: str, parameters: dict | None = None) -> list[list]:
        """Execute a SELECT and return all rows as a list of lists."""
        client  = self._get_client()
        stmt_id = self._execute_statement(sql, parameters)
        self._wait_for_completion(stmt_id)

        rows, next_token = [], None
        while True:
            kwargs = {"Id": stmt_id}
            if next_token:
                kwargs["NextToken"] = next_token
            result = client.get_statement_result(**kwargs)
            for row in result["Records"]:
                rows.append([
                    list(cell.values())[0] if cell else None
                    for cell in row
                ])
            next_token = result.get("NextToken")
            if not next_token:
                break

        log.info("Query returned %d rows.", len(rows))
        return rows

    def get_first(self, sql: str, parameters: dict | None = None) -> list | None:
        """Execute a SELECT and return the first row, or None."""
        rows = self.get_records(sql, parameters)
        return rows[0] if rows else None

    def get_pandas_df(self, sql: str, parameters: dict | None = None):
        """Return query results as a pandas DataFrame."""
        import pandas as pd
        client  = self._get_client()
        stmt_id = self._execute_statement(sql, parameters)
        self._wait_for_completion(stmt_id)

        result = client.get_statement_result(Id=stmt_id)
        columns = [c["label"] for c in result["ColumnMetadata"]]
        rows = []
        for row in result["Records"]:
            rows.append([list(cell.values())[0] if cell else None for cell in row])

        return pd.DataFrame(rows, columns=columns)
