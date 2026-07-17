from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# === DUMMY FUNCTIONS ===
# Definisikan fungsi agar PythonOperator tidak error saat dipanggil
def extract_from_source():
    print("Extracting data...")

def transform_data():
    print("Transforming data...")

def validate_data():
    print("Validating data...")

def load_to_bigquery():
    print("Loading to BigQuery...")

def generate_summary():
    print("Generating summary report...")

def send_slack_alert():
    print("Sending Slack notification...")


# === DEFAULT ARGS ===
default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'email': ['alert@company.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# === DAG DEFINITION ===
with DAG(
    dag_id='etl_ecommerce_daily',
    default_args=default_args,
    description='Daily ETL pipeline untuk data transaksi e-commerce',
    schedule='0 6 * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'ecommerce', 'daily'],
) as dag:

    start = EmptyOperator(task_id='start')

    extract = PythonOperator(
        task_id='extract_orders',
        python_callable=extract_from_source,
    )

    transform = PythonOperator(
        task_id='transform_and_clean',
        python_callable=transform_data,
    )

    validate = PythonOperator(
        task_id='validate_quality',
        python_callable=validate_data,
    )

    load = PythonOperator(
        task_id='load_to_warehouse',
        python_callable=load_to_bigquery,
    )

    report = PythonOperator(
        task_id='generate_report',
        python_callable=generate_summary,
    )

    notify = PythonOperator(
        task_id='send_notification',
        python_callable=send_slack_alert,
    )

    end = EmptyOperator(task_id='end')

    # === TASK DEPENDENCIES ===
    start >> extract >> transform >> validate >> load >> report >> notify >> end