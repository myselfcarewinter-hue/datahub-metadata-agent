from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id='orders_ingestion_dag',
    start_date=datetime(2023, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['orders', 'dbt', 'ingestion'],
    doc_md="""
    ### Orders Ingestion DAG
    This DAG orchestrates the ingestion and initial transformation of `orders` data.
    It checks for source data availability and triggers the dbt `stg_orders` model build.
    """
) as dag:
    check_source_data = PostgresOperator(
        task_id='check_source_data_availability',
        postgres_conn_id='postgres_default', # Assuming a PostgreSQL connection ID configured in Airflow
        sql="SELECT 1 FROM my_company.public.orders LIMIT 1;",
        # This query checks if the source table exists and is accessible. 
        # A failure here will prevent downstream tasks.
    )

    trigger_dbt_run = BashOperator(
        task_id='trigger_dbt_orders_model_build',
        bash_command='cd /path/to/your/dbt/project && dbt build --select stg_orders --profile your_dbt_profile',
        # IMPORTANT: Replace `/path/to/your/dbt/project` with the actual path to your dbt project directory.
        # IMPORTANT: Replace `your_dbt_profile` with the correct dbt profile name for your environment (e.g., 'prod').
        # `dbt build` will run the model and associated tests.
    )

    check_source_data >> trigger_dbt_run
