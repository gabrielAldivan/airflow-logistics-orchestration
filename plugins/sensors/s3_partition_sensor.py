"""
Custom Sensor: S3PartitionSensor

Waits for a specific Hive-style partition to appear in an S3 path.
More precise than S3KeySensor for partitioned data lakes:

  s3://bucket/freight/year=2024/month=03/day=15/_SUCCESS

The _SUCCESS marker file (written by Spark/Glue) confirms the partition
write completed atomically — avoids reading partially written partitions.

Usage:
    S3PartitionSensor(
        task_id="wait_for_silver_partition",
        bucket="logistics-pipeline-dev-silver",
        prefix_template="freight/year={year}/month={month}/day={day}/",
        success_marker="_SUCCESS",    # Spark atomicity marker
        aws_conn_id="aws_default",
        poke_interval=120,
        timeout=3600,
        mode="reschedule",
    )
"""
from __future__ import annotations

import logging
from datetime import datetime

import boto3
from airflow.sensors.base import BaseSensorOperator

log = logging.getLogger(__name__)


class S3PartitionSensor(BaseSensorOperator):
    """
    Pokes S3 for a partition path + optional success marker file.

    template_fields: prefix_template supports Airflow macros ({{ ds }}, etc.)
    """

    template_fields = ("bucket", "prefix_template", "success_marker")

    def __init__(
        self,
        *,
        bucket: str,
        prefix_template: str,
        success_marker: str = "_SUCCESS",
        aws_conn_id: str = "aws_default",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.bucket           = bucket
        self.prefix_template  = prefix_template
        self.success_marker   = success_marker
        self.aws_conn_id      = aws_conn_id

    def _get_s3_client(self):
        import boto3
        return boto3.client("s3")

    def poke(self, context: dict) -> bool:
        """
        Returns True when the partition path contains the success marker.
        Uses prefix_template rendered by Airflow's template engine.
        """
        ds: str = context["ds"]
        dt = datetime.strptime(ds, "%Y-%m-%d")

        prefix = self.prefix_template.format(
            year=dt.strftime("%Y"),
            month=dt.strftime("%m"),
            day=dt.strftime("%d"),
            ds=ds,
        )
        target_key = f"{prefix.rstrip('/')}/{self.success_marker}"
        full_path  = f"s3://{self.bucket}/{target_key}"

        log.info("Poking for partition marker: %s", full_path)

        s3 = self._get_s3_client()
        try:
            s3.head_object(Bucket=self.bucket, Key=target_key)
            log.info("Partition ready: %s", full_path)
            return True
        except s3.exceptions.ClientError as exc:
            if exc.response["Error"]["Code"] == "404":
                log.info("Partition not yet available: %s", full_path)
                return False
            raise   # unexpected error — let Airflow handle it
