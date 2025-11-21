import os
from datetime import datetime, timedelta

import pandas as pd
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import \
    SparkSubmitOperator
from sqlalchemy import create_engine

from airflow import DAG

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
    "execution_timeout": timedelta(minutes=10),  # Increase timeout to 10 minutes
}


with DAG(
    dag_id="etl_spark_postgres_demo",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["data-bytes", "etl", "airflow"],
) as dag:

    # Use BashOperator to run the simple Python script instead of SparkSubmitOperator
    # This avoids all the Spark connection complexities
    run_transform = BashOperator(
        task_id="run_transform",
        bash_command="python /opt/spark-apps/transform_simple.py",
    )


def load_data_to_postgres(**context):
    """Load data from CSV to PostgreSQL."""
    import glob
    import os

    import pandas as pd
    from sqlalchemy import create_engine

    # Path to the transformed data
    path = "/tmp/transformed.csv"

    try:
        # Find CSV files
        csv_files = glob.glob(os.path.join(path, "*.csv"))

        if not csv_files:
            print(f"No CSV files found in {path}")
            print(f"Contents of /tmp: {os.listdir('/tmp')}")
            raise Exception(f"No CSV files found in {path}")

        # Read the first CSV file
        print(f"Reading data from {csv_files[0]}")
        df = pd.read_csv(csv_files[0])
        print(f"Read {len(df)} rows from CSV")

        # Insert into PostgreSQL
        engine = create_engine(
            "postgresql+psycopg2://airflow:airflow@postgres:5432/airflow_db"
        )

        # Insert data
        print("Inserting data into PostgreSQL...")
        df.to_sql("customers", engine, if_exists="append", index=False)
        print(f"Successfully inserted {len(df)} rows into PostgreSQL")

    except Exception as e:
        print(f"Error in load_data_to_postgres: {str(e)}")
        raise


load_to_db = PythonOperator(
    task_id="load_to_postgres",
    python_callable=load_data_to_postgres,
)


run_transform >> load_to_db
