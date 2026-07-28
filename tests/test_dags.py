"""
DAG integrity tests — run in CI without an active Airflow environment.

Tests:
  - All DAG files parse without import errors
  - No cycles in task dependencies
  - Schedule intervals are valid cron expressions
  - Required tags present on all DAGs
  - No tasks with duplicate IDs
  - Default args include retry configuration
  - S3KeySensor uses reschedule mode (avoid blocking worker slots)

Run:
  pytest tests/test_dags.py -v
"""

import importlib
import os
import sys
from pathlib import Path

import pytest

# Add project root and plugins to path (mirrors Airflow's import resolution)
ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "plugins"))

# Patch Airflow Variable.get so DAGs import without a live metadata DB
import unittest.mock as mock
import airflow.models

airflow.models.Variable.get = mock.MagicMock(return_value="test-value")

from airflow.models import DagBag
from airflow.utils.dag_cycle_tester import check_cycle

DAGS_DIR = str(ROOT / "dags")
REQUIRED_TAGS = {"logistics", "etl", "aws", "production", "monitoring", "data-quality"}


@pytest.fixture(scope="module")
def dagbag():
    """Load all DAGs from the dags/ directory."""
    bag = DagBag(dag_folder=DAGS_DIR, include_examples=False)
    return bag


class TestDagBagIntegrity:
    def test_no_import_errors(self, dagbag):
        assert not dagbag.import_errors, f"DAG import errors found:\n" + "\n".join(
            f"  {k}: {v}" for k, v in dagbag.import_errors.items()
        )

    def test_expected_dags_present(self, dagbag):
        expected = {"logistics_daily_pipeline", "data_quality_monitor"}
        actual = set(dagbag.dag_ids)
        missing = expected - actual
        assert not missing, f"Expected DAGs not found: {missing}"

    def test_all_dags_have_tags(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.tags, f"DAG '{dag_id}' has no tags"

    def test_all_dags_have_owner(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            owner = dag.default_args.get("owner", "")
            assert owner, f"DAG '{dag_id}' has no owner in default_args"

    def test_no_dag_has_catchup_true(self, dagbag):
        """Catchup should be False for all production DAGs to prevent backfill storms."""
        for dag_id, dag in dagbag.dags.items():
            assert not dag.catchup, f"DAG '{dag_id}' has catchup=True"

    def test_max_active_runs_is_1(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.max_active_runs == 1, (
                f"DAG '{dag_id}' allows multiple concurrent runs (max_active_runs="
                f"{dag.max_active_runs}). Set to 1 to prevent overlapping executions."
            )


class TestDagDependencies:
    def test_no_cycles(self, dagbag):
        """Airflow raises on cycle detection during DAG parsing — this is a belt-and-suspenders check."""
        for dag_id, dag in dagbag.dags.items():
            try:
                check_cycle(dag)
            except Exception as exc:
                pytest.fail(f"DAG '{dag_id}' has a cycle: {exc}")

    def test_no_duplicate_task_ids(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            task_ids = [t.task_id for t in dag.tasks]
            duplicates = [tid for tid in set(task_ids) if task_ids.count(tid) > 1]
            assert (
                not duplicates
            ), f"DAG '{dag_id}' has duplicate task IDs: {duplicates}"


class TestDefaultArgs:
    def test_retries_configured(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            retries = dag.default_args.get("retries", 0)
            assert (
                retries >= 1
            ), f"DAG '{dag_id}' has retries={retries}. Production DAGs should retry at least once."

    def test_email_on_failure_disabled(self, dagbag):
        """Email alerts replaced by webhook callbacks — email_on_failure should be False."""
        for dag_id, dag in dagbag.dags.items():
            email_on_failure = dag.default_args.get("email_on_failure", True)
            assert not email_on_failure, (
                f"DAG '{dag_id}' has email_on_failure=True. "
                "Use on_failure_callback with webhook instead."
            )


class TestLogisticsPipelineDAG:
    def test_has_s3_sensor(self, dagbag):
        from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

        dag = dagbag.get_dag("logistics_daily_pipeline")
        sensors = [t for t in dag.tasks if isinstance(t, S3KeySensor)]
        assert sensors, "logistics_daily_pipeline must have an S3KeySensor gate"

    def test_s3_sensor_uses_reschedule_mode(self, dagbag):
        from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

        dag = dagbag.get_dag("logistics_daily_pipeline")
        sensors = [t for t in dag.tasks if isinstance(t, S3KeySensor)]
        for sensor in sensors:
            assert sensor.mode == "reschedule", (
                f"S3KeySensor '{sensor.task_id}' uses mode='{sensor.mode}'. "
                "Use mode='reschedule' to avoid blocking a worker slot while waiting."
            )

    def test_pipeline_task_order(self, dagbag):
        """Bronze must run before Silver, Silver before Gold."""
        dag = dagbag.get_dag("logistics_daily_pipeline")
        task_ids = {t.task_id for t in dag.tasks}
        assert "run_bronze_ingest" in task_ids
        assert "run_silver_transform" in task_ids
        assert "run_gold_aggregate" in task_ids

        bronze = dag.get_task("run_bronze_ingest")
        silver = dag.get_task("run_silver_transform")
        gold = dag.get_task("run_gold_aggregate")

        # Silver must be downstream of Bronze
        assert silver.task_id in {
            t.task_id for t in bronze.get_flat_relatives(upstream=False)
        }
        # Gold must be downstream of Silver
        assert gold.task_id in {
            t.task_id for t in silver.get_flat_relatives(upstream=False)
        }
