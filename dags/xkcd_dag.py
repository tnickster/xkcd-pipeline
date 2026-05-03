"""
XKCD Comic Pipeline DAG

Runs on Monday, Wednesday, and Friday — mirroring XKCD's publish schedule.
Polls hourly until a new comic is found, then runs the full pipeline:
    1. fetch.py — incremental ingest of new comics
    2. dbt run  — rebuild dim/fact models
    3. dbt test — validate data quality gates
"""
from datetime import datetime, timedelta

import requests
import logging
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.models import Variable

PROJECT_ROOT = Variable.get("project_root")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s = %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

default_args = {
    'owner': 'nick',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
}


def check_for_new_comic():
    """Check if a new comic exists on XKCD that isn't in BigQuery yet.
    Returns True to proceed with pipeline, False to skip all downstream tasks.
    """
    from google.cloud import bigquery

    # Get latest comic from XKCD API
    response = requests.get("https://xkcd.com/info.0.json", timeout=10)
    response.raise_for_status()
    latest_xkcd_num = response.json()["num"]

    # Get latest comic in BigQuery
    client = bigquery.Client(project="xkcd-pipeline")
    query = """
        SELECT MAX(num) as max_num
        FROM `xkcd-pipeline.xkcd_raw.raw_comics`
    """
    result = client.query(query).result()
    latest_bq_num = 0
    for row in result:
        latest_bq_num = row.max_num if row.max_num else 0

    logger.info(f"Latest XKCD: #{latest_xkcd_num}, Latest in BQ: #{latest_bq_num}")

    if latest_xkcd_num > latest_bq_num:
        logger.info(f"New comic found: #{latest_xkcd_num} — proceeding with ingestion")
        return True

    logger.info("No new comic found — skipping pipeline")
    return False


with DAG(
    dag_id='xkcd_comic_pipeline',
    description='Incremental XKCD comic ingestion and transformation',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval='0 * * * 1,3,5',
    catchup=False,
    tags=['xkcd', 'ingestion', 'dbt'],
) as dag:

    check_comic = ShortCircuitOperator(
        task_id='check_for_new_comic',
        python_callable=check_for_new_comic,
    )

    ingest = BashOperator(
        task_id='ingest_new_comics',
        bash_command=f'cd {PROJECT_ROOT}/ingestion && python fetch.py',
    )

    dbt_run = BashOperator(
        task_id='dbt_run',
        bash_command=f'cd {PROJECT_ROOT}/xkcd_dbt && dbt run',
    )

    dbt_test = BashOperator(
        task_id='dbt_test',
        bash_command=f'cd {PROJECT_ROOT}/xkcd_dbt && dbt test',
    )

    check_comic >> ingest >> dbt_run >> dbt_test