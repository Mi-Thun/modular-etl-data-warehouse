from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.models import DagRun, Variable
from airflow.utils.state import DagRunState

# --- Shared settings ---
default_args = {
    'owner': 'dwh-team',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
    'execution_timeout': timedelta(hours=2),
}

DBT_PROJECT_DIR = '/opt/dbt'
DBT_PROFILES_DIR = '/opt/dbt'
DBT_BIN = '/home/airflow/.local/bin/dbt'

def check_dag_enabled(var_name: str, default: bool = True):
    def _check(**context) -> str:
        try:
            enabled = Variable.get(var_name, default_var=str(default).lower())
            return 'run_dbt' if enabled.lower() == 'true' else 'skip_dbt'
        except:
            return 'run_dbt' if default else 'skip_dbt'
    return _check

def get_most_recent_dag_run(external_dag_id: str):
    def _get_execution_date(execution_date, **context):
        dag_runs = DagRun.find(
            dag_id=external_dag_id,
            state=DagRunState.SUCCESS,
        )
        if dag_runs:
            dag_runs.sort(key=lambda x: x.execution_date, reverse=True)
            return dag_runs[0].execution_date
        return execution_date
    return _get_execution_date

# --- Business Central DAG ---
with DAG(
    dag_id='dbt_run_business_central',
    default_args=default_args,
    description='Run DBT transformations for Business Central data',
    schedule_interval='0 9 * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['transformation', 'dbt', 'business_central'],
    max_active_runs=1,
) as dag:
    
    wait_for_ingestion = ExternalTaskSensor(
        task_id='wait_for_bc_ingestion',
        external_dag_id='business_central_ingestion',
        external_task_id='log_completion',
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        mode='reschedule',
        timeout=3600,
        poke_interval=60,
        execution_date_fn=get_most_recent_dag_run('business_central_ingestion'),
    )
    
    check_enabled = BranchPythonOperator(
        task_id='check_enabled',
        python_callable=check_dag_enabled('dbt_bc_enabled', True),
    )
    
    skip_dbt = EmptyOperator(task_id='skip_dbt')
    
    run_dbt = BashOperator(
        task_id='run_dbt',
        bash_command=f'''
            cd {DBT_PROJECT_DIR} && \
            {DBT_BIN} run --profiles-dir {DBT_PROFILES_DIR} --select tag:business_central --target prod
        ''',
        env={
            'DBT_PROFILES_DIR': DBT_PROFILES_DIR,
            'POSTGRES_HOST': os.environ.get('POSTGRES_HOST', 'postgres'),
            'POSTGRES_PORT': os.environ.get('POSTGRES_PORT', '5432'),
            'POSTGRES_USER': os.environ.get('POSTGRES_USER', 'dwh'),
            'POSTGRES_PASSWORD': os.environ.get('POSTGRES_PASSWORD', 'dwh123'),
            'POSTGRES_DB': os.environ.get('POSTGRES_DB', 'dwh'),
        },
    )
    
    test_dbt = BashOperator(
        task_id='test_dbt',
        bash_command=f'''
            cd {DBT_PROJECT_DIR} && \
            {DBT_BIN} test --profiles-dir {DBT_PROFILES_DIR} --select tag:business_central --target prod
        ''',
        env={
            'DBT_PROFILES_DIR': DBT_PROFILES_DIR,
            'POSTGRES_HOST': os.environ.get('POSTGRES_HOST', 'postgres'),
            'POSTGRES_PORT': os.environ.get('POSTGRES_PORT', '5432'),
            'POSTGRES_USER': os.environ.get('POSTGRES_USER', 'dwh'),
            'POSTGRES_PASSWORD': os.environ.get('POSTGRES_PASSWORD', 'dwh123'),
            'POSTGRES_DB': os.environ.get('POSTGRES_DB', 'dwh'),
        },
    )
    
    complete = EmptyOperator(task_id='complete', trigger_rule='none_failed_min_one_success')
    
    wait_for_ingestion >> check_enabled >> [skip_dbt, run_dbt]
    run_dbt >> test_dbt >> complete
    skip_dbt >> complete
