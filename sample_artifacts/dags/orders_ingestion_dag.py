from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowException

def _extract_orders_data_mock():
    """
    A mock function to simulate extraction of orders data.
    In a real scenario, this might involve fetching data from the source,
    performing initial filtering, and potentially landing it in a raw staging area
    (e.g., S3, GCS, or another database table) for dbt to pick up.
    For this exercise, we assume the data is available in the source database
    and dbt will directly query it.
    """
    print("Simulating extraction of orders data from Postgres. Data is ready for dbt.")
    # In a real scenario, you might have code here to:
    # - Connect to the source DB
    # - Fetch data
    # - Write to a staging file/table
    pass

def _run_validation_checks(**kwargs):
    """
    Performs data quality checks on the orders table using PostgresHook.
    Raises an AirflowException if any validation fails.
    """
    pg_hook = PostgresHook(postgres_conn_id="postgres_default") # Assumes a connection named 'postgres_default'
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    # Validation queries
    validation_queries = {
        "null_order_id": "SELECT COUNT(*) FROM my_company.public.orders WHERE order_id IS NULL;",
        "null_total_amount": "SELECT COUNT(*) FROM my_company.public.orders WHERE total_amount IS NULL;",
        "invalid_order_status": "SELECT COUNT(*) FROM my_company.public.orders WHERE order_status NOT IN ('COMPLETED', 'PENDING', 'CANCELLED');"
    }

    failures = {}
    for check, query in validation_queries.items():
        cursor.execute(query)
        result = cursor.fetchone()[0]
        if result > 0:
            failures[check] = result
    
    cursor.close()
    conn.close()

    if failures:
        raise AirflowException(f"Data validation failed for orders: {failures}")
    else:
        print("Orders data validation successful.")

with DAG(
    dag_id="orders_ingestion_dag",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule=None, # Or specify a schedule, e.g., '@daily'
    catchup=False,
    tags=["postgres", "ingestion", "orders", "dbt"],
    description="DAG for ingesting orders data, performing basic validation, and triggering dbt transformations.",
) as dag:
    extract_orders_data = PythonOperator(
        task_id="extract_orders_data_mock",
        python_callable=_extract_orders_data_mock,
    )

    validate_orders_data = PythonOperator(
        task_id="validate_orders_data",
        python_callable=_run_validation_checks,
    )

    run_dbt_transformations = BashOperator(
        task_id="run_dbt_transformations",
        bash_command="dbt run --models stg_orders --project-dir /path/to/your/dbt/project",
        env={
            "DBT_PROFILES_DIR": "/path/to/your/dbt/profiles" # IMPORTANT: Update with your dbt project and profiles paths
        }
    )

    extract_orders_data >> validate_orders_data >> run_dbt_transformations
