from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import pandas as pd
import psycopg2
import os

# Default DAG arguments
default_args = {
    'owner': 'data_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
dag = DAG(
    'sales_data_pipeline',
    default_args=default_args,
    description='Basic ETL pipeline with dbt transformation',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 15),
    catchup=False,
)

# Task 1: Load CSV to PostgreSQL
def load_csv_to_postgres():
    """Load CSV file to raw.sales_data table"""
    #Docker
    #csv_path = '/opt/airflow/sales_sample.csv'
    #Windows cmd
    #csv_path = r'D:\Workspace\PTNGlobal_Training\Data-Engineering\data-engineering-exercise\sales_sample.csv'
    #linux
    csv_path = r'/mnt/d/Workspace/PTNGlobal_Training/Data-Engineering/data-engineering-exercise/sales_sample.csv'
    # Ensure file exists to avoid hanging on read
    if not os.path.exists(csv_path):
        print(f"Error: File not found at {csv_path}")
        return

    df = pd.read_csv(csv_path)
    
    conn = psycopg2.connect(
        #host='postgres',  # Service name in docker-compose
        host='localhost',
        database='data_engineering_exercise',
        user='postgres',
        password='Ahihi123', 
        port=5432
    )
    
    cursor = conn.cursor()
    
    # Use try-except to catch errors and close connection properly
    try:
        # Create schema if it doesn't exist (Airflow worker needs permission)
        cursor.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        cursor.execute("TRUNCATE TABLE raw.sales_data RESTART IDENTITY CASCADE;")
        
        for _, row in df.iterrows():
            insert_query = """
            INSERT INTO raw.sales_data 
            (product_name, category, price, quantity_sold, sale_date, region)
            VALUES (%s, %s, %s, %s, %s, %s)
            """
            cursor.execute(insert_query, tuple(row))
        
        conn.commit()
        print(f"Successfully loaded {len(df)} rows.")
    except Exception as e:
        print(f"Error occurred: {e}")
        conn.rollback()
    finally:
        cursor.close()
        conn.close()

# Define Tasks
load_task = PythonOperator(
    task_id='load_csv_to_postgres',
    python_callable=load_csv_to_postgres,
    dag=dag,
)

# Task 2: Run dbt models
dbt_run_task = BashOperator(
    task_id='run_dbt_models',
    #bash_command='cd D:\\Workspace\\PTNGlobal_Training\\Data-Engineering\\data-engineering-exercise\\sales_analytics && dbt run --profiles-dir .',
    #Linux
    bash_command='cd /mnt/d/Workspace/PTNGlobal_Training/Data-Engineering/data-engineering-exercise/sales_analytics && dbt run --profiles-dir .',
    #Docker
    #bash_command='cd /opt/airflow/sales_analytics && dbt run --profiles-dir .',
    dag=dag,
)

# Task 3: Run dbt tests (optional)
dbt_test_task = BashOperator(
    task_id='run_dbt_tests',
    #bash_command='cd D:\\Workspace\\PTNGlobal_Training\\Data-Engineering\\data-engineering-exercise\\sales_analytics && dbt test --profiles-dir .',
    #Linux
    bash_command='cd /mnt/d/Workspace/PTNGlobal_Training/Data-Engineering/data-engineering-exercise/sales_analytics && dbt test --profiles-dir .',
    #Docker
    #bash_command='cd /opt/airflow/sales_analytics && dbt test --profiles-dir .',
    dag=dag,
)

# Set task dependencies
load_task >> dbt_run_task >> dbt_test_task