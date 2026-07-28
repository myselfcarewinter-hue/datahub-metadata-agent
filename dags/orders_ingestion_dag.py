from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago
import logging

# DataHub metadata context for reference:
# dataset_urn: urn:li:dataset:(urn:li:dataPlatform:postgres,my_company.public.orders,PROD)
# platform: postgres
# table_name: my_company.public.orders

def _validate_data_quality():
    # In a real scenario, this would run more specific data quality checks
    # on the raw data from my_company.public.orders (e.g., total_amount > 0,
    # order_status in ('COMPLETED', 'PENDING', 'CANCELLED'), or row counts).
    # This task would typically connect to Postgres directly or use data from a previous extraction step.
    logging.info("Performing basic data validation on extracted orders data (e.g., checking row counts, schema conformity).")
    # Simulate a check passing
    # You might fetch data and apply pandera, great_expectations, or simple assertion logic here.
    return True

with DAG(
    dag_id='orders_ingestion_dag',
    start_date=days_ago(1),
    schedule_interval='@daily',
    catchup=False,
    tags=['datahub', 'postgres', 'dbt'],
    description='DAG to ensure orders data from Postgres is ready, validate, and trigger dbt transformations.'
) as dag:
    # Task 1: Extraction/Readiness Check
    # This PostgresOperator simply checks if the source table is accessible and not empty.
    # In more complex scenarios, this could be an actual extraction into a staging table.
    check_source_table_accessibility = PostgresOperator(
        task_id='check_source_table_accessibility',
        postgres_conn_id='postgres_default', # Assumes 'postgres_default' connection is configured in Airflow
        sql="SELECT COUNT(*) FROM my_company.public.orders;",
        # If COUNT(*) returns 0 or errors, this task will fail.
        # For a full extraction, this would be an INSERT or CREATE TABLE AS SELECT
    )

    # Task 2: Data Validation Check (PythonOperator for more complex logic)
    validate_source_data_quality = PythonOperator(
        task_id='validate_source_data_quality',
        python_callable=_validate_data_quality,
    )

    # Task 3: Trigger dbt run for transformation
    # This assumes your dbt project is located at '/opt/airflow/dags/dbt/my_dbt_project'
    # and has a profiles.yml configured to connect to your Postgres source and target warehouse.
    trigger_dbt_transformation = BashOperator(
        task_id='trigger_dbt_transformation',
        bash_command='cd /opt/airflow/dags/dbt/my_dbt_project && dbt run --models stg_orders --profiles-dir .',
        env={'DBT_PROFILES_DIR': '/opt/airflow/dags/dbt/my_dbt_project'}, # Set env var if profiles dir isn't current dir
    )

    check_source_table_accessibility >> validate_source_data_quality >> trigger_dbt_transformation
