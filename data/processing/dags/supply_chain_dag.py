from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'supply_chain_etl',
    default_args=default_args,
    description='ETL pipeline for supply chain data',
    schedule_interval=timedelta(days=1),
    start_date=days_ago(1),
    tags=['supply_chain'],
) as dag:

    # In a real production env, you'd use SparkSubmitOperator
    # Here we assume spark-submit is available or we run python script directly if pyarrow/pandas is enough
    # For this plan, we'll try to execute the python script that generates data
    
    etl_task = BashOperator(
        task_id='generate_training_data',
        bash_command='python /opt/airflow/processing_scripts/etl_job.py', 
        # Note: In docker-compose, we mapped ./data/processing/dags to /opt/airflow/dags
        # etl_job.py is in data/processing/etl_job.py, so it is NOT in dags folder. 
        # We need to adjust volume mounts or move etl_job.py.
    )

    # Placeholder for model training trigger
    train_model = BashOperator(
        task_id='trigger_model_training',
        bash_command='echo "Triggering training..."',
    )

    etl_task >> train_model

