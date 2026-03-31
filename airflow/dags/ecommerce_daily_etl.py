"""
Daily E-Commerce ETL Pipeline DAG
Orchestrates: extract → validate → load → transform → quality check → notify
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
    BigQueryCheckOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable

from plugins.kafka_to_gcs import KafkaToGCSExporter #local plugin

logger = logging.getLogger(__name__)

# Config
DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email":            ["data-alerts@company.com"],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

GCP_PROJECT     = Variable.get("gcp_project",     default_var="my-ecomm-project")
BQ_DATASET_RAW  = Variable.get("bq_dataset_raw",  default_var="raw")
BQ_DATASET_MART = Variable.get("bq_dataset_mart", default_var="marts")
GCS_BUCKET      = Variable.get("gcs_bucket",      default_var="ecomm-data-lake")
SLACK_CONN_ID   = "slack_webhook"
DBT_PROJECT_DIR = "/opt/airflow/dbt"


# Slack Alerting 
def on_failure_callback(context):
    dag_id  = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    run_id  = context["run_id"]
    log_url = context["task_instance"].log_url
    SlackWebhookOperator(
        task_id="slack_failure",
        slack_webhook_conn_id=SLACK_CONN_ID,
        message=(
            f":red_circle: *Pipeline Failure*\n"
            f"DAG: `{dag_id}` | Task: `{task_id}`\n"
            f"Run: `{run_id}`\n<{log_url}|View Logs>"
        ),
    ).execute(context)


# DAG Definition 
with DAG(
    dag_id="ecommerce_daily_etl",
    description="Daily ETL: Kafka → GCS → BigQuery → dbt",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",      # 02:00 UTC daily
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "etl", "daily"],
    on_failure_callback=on_failure_callback,
    doc_md="""
# E-Commerce Daily ETL
Loads the previous day's orders, payments, and user events from Kafka/GCS
into BigQuery, then runs dbt transformations and Great Expectations quality checks.
    """,
) as dag:

    #  1. Extract: drain Kafka topics to GCS 
    @task(task_id="extract_orders_to_gcs")
    def extract_orders(logical_date=None, **ctx):
        """Drain yesterday's orders partition from Kafka → GCS Parquet."""
        date_str = (logical_date - timedelta(days=1)).strftime("%Y-%m-%d")
        exporter = KafkaToGCSExporter(
            topic="orders",
            bucket=GCS_BUCKET,
            prefix=f"raw/orders/date={date_str}",
            date_str=date_str,
        )
        row_count = exporter.run()
        logger.info(f"Exported {row_count:,} order rows for {date_str}")
        return {"date": date_str, "rows": row_count}

    @task(task_id="extract_payments_to_gcs")
    def extract_payments(logical_date=None, **ctx):
        date_str = (logical_date - timedelta(days=1)).strftime("%Y-%m-%d")
        exporter = KafkaToGCSExporter(
            topic="payments",
            bucket=GCS_BUCKET,
            prefix=f"raw/payments/date={date_str}",
            date_str=date_str,
        )
        row_count = exporter.run()
        return {"date": date_str, "rows": row_count}

    @task(task_id="extract_user_events_to_gcs")
    def extract_user_events(logical_date=None, **ctx):
        date_str = (logical_date - timedelta(days=1)).strftime("%Y-%m-%d")
        exporter = KafkaToGCSExporter(
            topic="user-events",
            bucket=GCS_BUCKET,
            prefix=f"raw/user_events/date={date_str}",
            date_str=date_str,
        )
        row_count = exporter.run()
        return {"date": date_str, "rows": row_count}

    # 2. Load: GCS → BigQuery (incremental) 
    @task_group(group_id="load_to_bigquery")
    def load_group(orders_meta, payments_meta, events_meta):

        load_orders = GCSToBigQueryOperator(
            task_id="load_orders",
            bucket=GCS_BUCKET,
            source_objects=["raw/orders/date={{ macros.ds_add(ds, -1) }}/*.parquet"],
            destination_project_dataset_table=f"{GCP_PROJECT}.{BQ_DATASET_RAW}.orders",
            source_format="PARQUET",
            write_disposition="WRITE_APPEND",
            time_partitioning={"type": "DAY", "field": "created_at"},
            schema_update_options=["ALLOW_FIELD_ADDITION"],
            autodetect=True,
        )

        load_payments = GCSToBigQueryOperator(
            task_id="load_payments",
            bucket=GCS_BUCKET,
            source_objects=["raw/payments/date={{ macros.ds_add(ds, -1) }}/*.parquet"],
            destination_project_dataset_table=f"{GCP_PROJECT}.{BQ_DATASET_RAW}.payments",
            source_format="PARQUET",
            write_disposition="WRITE_APPEND",
            time_partitioning={"type": "DAY", "field": "processed_at"},
            autodetect=True,
        )

        load_events = GCSToBigQueryOperator(
            task_id="load_user_events",
            bucket=GCS_BUCKET,
            source_objects=["raw/user_events/date={{ macros.ds_add(ds, -1) }}/*.parquet"],
            destination_project_dataset_table=f"{GCP_PROJECT}.{BQ_DATASET_RAW}.user_events",
            source_format="PARQUET",
            write_disposition="WRITE_APPEND",
            time_partitioning={"type": "DAY", "field": "timestamp"},
            autodetect=True,
        )

    # 3. Data Quality: Great Expectations 
    @task(task_id="run_great_expectations")
    def run_great_expectations(**ctx):
        import subprocess, sys
        result = subprocess.run(
            ["great_expectations", "checkpoint", "run", "daily_etl_checkpoint"],
            capture_output=True, text=True, cwd="/opt/airflow/great_expectations"
        )
        logger.info(result.stdout)
        if result.returncode != 0:
            logger.error(result.stderr)
            raise ValueError("Great Expectations validation FAILED — halting pipeline")
        return "validation_passed"

    # 4. BQ sanity checks 
    check_orders_count = BigQueryCheckOperator(
        task_id="check_orders_count",
        sql="""
            SELECT COUNT(*) > 0
            FROM `{{ var.value.gcp_project }}.raw.orders`
            WHERE DATE(created_at) = DATE_SUB('{{ ds }}', INTERVAL 1 DAY)
        """,
        use_legacy_sql=False,
    )

    check_payment_rate = BigQueryCheckOperator(
        task_id="check_payment_success_rate",
        sql="""
            SELECT
              COUNTIF(status = 'COMPLETED') / COUNT(*) > 0.80
            FROM `{{ var.value.gcp_project }}.raw.payments`
            WHERE DATE(processed_at) = DATE_SUB('{{ ds }}', INTERVAL 1 DAY)
        """,
        use_legacy_sql=False,
    )

    # 5. dbt transformations
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"""
            cd {DBT_PROJECT_DIR} && \
            dbt run \
              --profiles-dir /opt/airflow/dbt \
              --target prod \
              --vars '{{"execution_date": "{{{{ ds }}}}"}}'
        """,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"""
            cd {DBT_PROJECT_DIR} && \
            dbt test \
              --profiles-dir /opt/airflow/dbt \
              --target prod
        """,
    )

    # 6. Update materialized views / refresh BI cache
    refresh_marts = BigQueryInsertJobOperator(
        task_id="refresh_revenue_summary",
        configuration={
            "query": {
                "query": """
                    CREATE OR REPLACE TABLE `{{ var.value.gcp_project }}.marts.revenue_daily_summary`
                    PARTITION BY DATE(order_date)
                    OPTIONS (require_partition_filter = false)
                    AS
                    SELECT
                        DATE(o.created_at)             AS order_date,
                        o.shipping_country,
                        i.category,
                        COUNT(DISTINCT o.order_id)     AS total_orders,
                        SUM(o.total_amount)            AS gross_revenue,
                        SUM(o.total_amount * 0.08)     AS tax_collected,
                        COUNT(DISTINCT o.user_id)      AS unique_customers
                    FROM `{{ var.value.gcp_project }}.raw.orders` o,
                         UNNEST(o.items) AS i
                    WHERE DATE(o.created_at) = DATE_SUB('{{ ds }}', INTERVAL 1 DAY)
                      AND o.status NOT IN ('CANCELLED')
                    GROUP BY 1, 2, 3
                """,
                "useLegacySql": False,
            }
        },
    )

    # 7. Success notification
    @task(task_id="notify_success")
    def notify_success(**ctx):
        logger.info("Daily ETL pipeline completed successfully")
        # In production: send Slack/PagerDuty success notification
        return "success"

    #  Wire up dependencies
    orders_meta   = extract_orders()
    payments_meta = extract_payments()
    events_meta   = extract_user_events()

    loaded = load_group(orders_meta, payments_meta, events_meta)

    ge_check  = run_great_expectations()
    bq_checks = [check_orders_count, check_payment_rate]

    loaded >> ge_check >> bq_checks >> dbt_run >> dbt_test >> refresh_marts >> notify_success()
