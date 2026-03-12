"""
Fleet Telemetry Pipeline — Airflow DAG
Orchestrates hourly validation, transformation, S3 write, Trino query, and alerting.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import boto3
import logging

logger = logging.getLogger(__name__)

S3_BUCKET = "fleet-telemetry-data"
S3_RAW_PREFIX = "raw/"
S3_PROCESSED_PREFIX = "processed/"

DEFAULT_ARGS = {
    "owner": "sayali-bhongade",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def validate_schema(**context):
    """Check that new S3 partitions exist for the current hour."""
    s3 = boto3.client("s3")
    execution_date = context["execution_date"]
    prefix = f"{S3_RAW_PREFIX}{execution_date.strftime('%Y-%m-%d/%H')}/"

    response = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix, MaxKeys=1)
    count = response.get("KeyCount", 0)

    if count == 0:
        raise ValueError(f"No raw data found at s3://{S3_BUCKET}/{prefix}. Pipeline may be down.")

    logger.info(f"Schema validation passed — data found at {prefix}")
    return count


def transform_data(**context):
    """Trigger PySpark transformation job via spark-submit."""
    import subprocess
    execution_date = context["execution_date"]
    date_str = execution_date.strftime("%Y-%m-%d")
    hour_str = execution_date.strftime("%H")

    cmd = [
        "spark-submit",
        "--master", "yarn",
        "--deploy-mode", "cluster",
        "--conf", "spark.executor.instances=4",
        "src/consumer.py",
        "--date", date_str,
        "--hour", hour_str,
    ]

    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed:\n{result.stderr}")

    logger.info(f"Transformation complete for {date_str}/{hour_str}")


def run_trino_query(**context):
    """Run quality-check query via Trino after S3 write."""
    import trino

    conn = trino.dbapi.connect(
        host="localhost",
        port=8080,
        user="airflow",
        catalog="hive",
        schema="fleet",
    )

    cursor = conn.cursor()
    execution_date = context["execution_date"]
    date_str = execution_date.strftime("%Y-%m-%d")
    hour_str = execution_date.strftime("%H")

    cursor.execute(f"""
        SELECT
            COUNT(DISTINCT vehicle_id)  AS active_vehicles,
            AVG(avg_speed_mph)          AS fleet_avg_speed,
            AVG(avg_battery_pct)        AS fleet_avg_battery,
            COUNT(*)                    AS total_records
        FROM fleet.telemetry_processed
        WHERE date = '{date_str}'
          AND hour = '{hour_str}'
    """)

    rows = cursor.fetchall()
    logger.info(f"Trino QC results for {date_str} {hour_str}:00 — {rows}")

    active_vehicles = rows[0][0] if rows else 0
    if active_vehicles < 100:
        raise ValueError(f"Only {active_vehicles} vehicles found — expected 100+. Check pipeline.")

    return rows


def alert_on_completion(**context):
    logger.info("Pipeline completed successfully. Dashboard data is fresh.")


with DAG(
    dag_id="telemetry_pipeline_dag",
    default_args=DEFAULT_ARGS,
    description="Hourly fleet telemetry pipeline: validate → transform → S3 → Trino → alert",
    schedule_interval="@hourly",
    start_date=days_ago(1),
    catchup=False,
    tags=["fleet", "telemetry", "data-engineering"],
) as dag:

    validate = PythonOperator(
        task_id="validate_schema",
        python_callable=validate_schema,
        provide_context=True,
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        provide_context=True,
    )

    write_s3 = BashOperator(
        task_id="verify_s3_write",
        bash_command=(
            "aws s3 ls s3://fleet-telemetry-data/processed/ --recursive --summarize "
            "| tail -2"
        ),
    )

    trino_check = PythonOperator(
        task_id="run_trino_query",
        python_callable=run_trino_query,
        provide_context=True,
    )

    complete = PythonOperator(
        task_id="alert_on_completion",
        python_callable=alert_on_completion,
        provide_context=True,
    )

    validate >> transform >> write_s3 >> trino_check >> complete
