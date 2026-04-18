# Airflow Logistics Orchestration

Production-grade Apache Airflow 2.8 setup orchestrating the AWS logistics data pipeline. Demonstrates the full Airflow ecosystem: TaskFlow API, AWS provider operators, and custom plugins (hook, operator, sensor) built from scratch.

## Architecture

```
                    ┌──────────────────────────────────────┐
                    │        Apache Airflow 2.8             │
                    │        CeleryExecutor                 │
                    │                                       │
                    │  DAG: logistics_daily_pipeline        │
                    │                                       │
  S3 raw data ─────► S3KeySensor (reschedule)              │
                    │      │                                │
                    │  GlueJobOperator (Bronze)             │
                    │      │                                │
                    │  GlueCrawlerOperator                  │
                    │      │                                │
                    │  GlueJobOperator (Silver)             │
                    │      │                                │
                    │  GlueDQOperator ◄── custom operator  │
                    │      │                                │
                    │  GlueJobOperator (Gold)               │
                    │      │                                │
                    │  RedshiftSQLOperator ×3              │
                    │      │                                │
                    │  validate_redshift_load() @task       │
                    └──────────────────────────────────────┘

  DAG: data_quality_monitor (daily)
    freshness check → volume anomaly (z-score) → revenue drift → persist metrics
```

## Project structure

```
airflow-logistics-orchestration/
├── dags/
│   ├── logistics_daily_pipeline.py   # Main ETL DAG — Bronze→Silver→Gold→Redshift
│   └── data_quality_monitor.py       # DQ monitoring DAG — anomaly + drift alerts
├── plugins/
│   ├── hooks/
│   │   └── redshift_serverless_hook.py   # Custom hook — Redshift Data API
│   ├── operators/
│   │   └── glue_dq_operator.py           # Custom operator — Glue job + DQ checks
│   └── sensors/
│       └── s3_partition_sensor.py        # Custom sensor — _SUCCESS marker check
├── tests/
│   └── test_dags.py                  # DAG integrity tests (DagBag, no live Airflow)
├── docker-compose.yml                # Full local stack — webserver, scheduler, worker, flower
└── requirements.txt
```

## Custom plugins

### `RedshiftServerlessHook`
Wraps the Redshift Data API (`boto3` `redshift-data` client) instead of the classic JDBC driver. Serverless doesn't expose a persistent endpoint — the Data API is the correct interface. Implements `run()`, `get_records()`, `get_first()`, `get_pandas_df()` with pagination and polling.

```python
hook = RedshiftServerlessHook(conn_id='redshift_serverless')
records = hook.get_records('SELECT COUNT(*) FROM gold.daily_kpis WHERE trip_date = %(date)s',
                           parameters={'date': '2024-01-15'})
```

### `GlueDQOperator`
Extends `GlueJobOperator` — runs the Glue job first, then evaluates a list of `DQCheck` dataclasses against Athena. If any check fails its threshold, the task fails atomically (the Glue job result is not enough to call it done).

```python
@dataclass
class DQCheck:
    name: str
    query: str        # Athena SQL returning a scalar
    threshold: float
    operator: str = "<"   # <, <=, >, >=, ==, !=
```

### `S3PartitionSensor`
Checks for a `_SUCCESS` marker file in a templated S3 prefix. Uses `reschedule` mode so the worker slot is released while waiting — no slot starvation on long waits.

```python
wait_for_partition = S3PartitionSensor(
    task_id='wait_for_raw_data',
    bucket='logistics-raw',
    prefix_template='freight/{{ ds_nodash }}/',
    success_marker='_SUCCESS',
    mode='reschedule',
    timeout=7200,
)
```

## DAGs

### `logistics_daily_pipeline` — runs at 06:00 UTC daily

```
wait_for_raw_data (S3KeySensor)
    └── run_bronze (GlueJobOperator)
            └── crawl_bronze (GlueCrawlerOperator)
                    └── run_silver (GlueJobOperator)
                            └── dq_check (GlueDQOperator — Athena quarantine rate)
                                    └── run_gold (GlueJobOperator)
                                            └── crawl_gold
                                                    ├── load_daily_kpis (RedshiftSQLOperator)
                                                    ├── load_route_performance
                                                    └── load_cargo_mix
                                                            └── validate_redshift_load (@task)
```

Key settings: `catchup=False`, `max_active_runs=1`, `retries=2`, `retry_delay=5min`.

### `data_quality_monitor` — runs at 08:00 UTC daily

Checks data health independently from the pipeline:
- **Freshness**: fails if Glue catalog `UpdateTime` is older than 26 hours
- **Volume anomaly**: computes 30-day rolling avg + stddev via Athena; alerts if z-score > 2.5
- **Revenue drift**: compares current week vs prior week avg revenue; alerts if drift > 15%
- Persists all metrics to Redshift for trend dashboards

## Running locally

```bash
# Start full stack (Airflow + Postgres + Redis + Celery worker + Flower)
docker compose up -d

# Airflow UI: http://localhost:8080  (admin / admin)
# Flower (Celery): http://localhost:5555

# Run DAG integrity tests without a live Airflow instance
pip install apache-airflow==2.8.1 apache-airflow-providers-amazon pytest
pytest tests/test_dags.py -v
```

## DAG testing strategy

Tests use `DagBag` to load all DAGs with a SQLite backend — no live Airflow, no Docker needed in CI. `airflow.models.Variable.get` is mocked to avoid `KeyError` on missing connections.

Assertions per DAG:
- No import errors
- `catchup=False` and `max_active_runs=1`
- No cycles in the task graph
- No duplicate task IDs
- All tasks have `retries >= 1`
- `email_on_failure=False` (Slack webhook used instead)
- Task order: Bronze precedes Silver, Silver precedes Gold
- `S3KeySensor` uses `mode='reschedule'`
