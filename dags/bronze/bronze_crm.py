from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator


DAG_ID = 'bronze_crmuser'
DESCRIPTIONS = 'converting postgres data to broze layer in datalake'
TASK_ID = 'postgres_to_bronze_layer'
TASK_NAME = 'postgres_to_bronze_layer_job'

def print_welcome():
    print ('--------- STARTING WORK ----- ')

def end_process():
    print ('--------- STARTING WORK ----- ')

default_args = {
    'owner': 'AI360',
    'start_date': datetime.now().replace(hour=0, minute=0, second=0, microsecond=0),
    # 'retries': 2,
    # 'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
    'depends_on_past': False,
}

# Define the DAG
with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description=DESCRIPTIONS,
    schedule=None,
    catchup=False,
) as dag:
    
    
    print_welcome_task = PythonOperator(
        task_id='print_welcome',
        python_callable=print_welcome,
        dag=dag
    )

    end_task = PythonOperator(
        task_id='end_task',
        python_callable=end_process,
        dag=dag
    )

print_welcome_task >> end_task 