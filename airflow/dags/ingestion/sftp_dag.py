"""
SFTP Ingestion DAG
Configurable DAG for extracting Excel reports from SFTP server (4 report types)
Uses lightweight extractor that saves to MinIO and PostgreSQL
"""

import os
import sys
from datetime import datetime, timedelta
from typing import Dict

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable

# Add utils path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from utils.sftp_extractor import extract_report

# Default arguments
default_args = {
    'owner': 'dwh-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}

def get_schedule():
    try:
        return Variable.get('sftp_schedule', default_var=os.getenv('SFTP_SCHEDULE', '0 8 * * *'))
    except:
        return os.getenv('SFTP_SCHEDULE', '0 8 * * *')

# SFTP Report configurations (4 report types)
REPORTS = {
    'order_report': {
        'enabled_var': 'sftp_load_order_report',
        'default_enabled': True,
        'file_pattern': 'Order_Report_*.xlsx',
        'description': 'Daily order summary report',
    },
    'sales_report': {
        'enabled_var': 'sftp_load_sales_report',
        'default_enabled': True,
        'file_pattern': 'Sales_Report_*.xlsx',
        'description': 'Sales by product report',
    },
    'velocity_report': {
        'enabled_var': 'sftp_load_velocity_report',
        'default_enabled': True,
        'file_pattern': 'Velocity_Report_*.xlsx',
        'description': 'Inventory velocity report',
    },
    'sales_by_country_report': {
        'enabled_var': 'sftp_load_sales_by_country_report',
        'default_enabled': True,
        'file_pattern': 'Sales_By_Country_*.xlsx',
        'description': 'Sales by geography report',
    },
}


def is_report_enabled(report_name: str) -> bool:
    """Check if a report is enabled via Airflow Variable or environment variable."""
    report_config = REPORTS.get(report_name, {})
    var_name = report_config.get('enabled_var', '')
    default = report_config.get('default_enabled', True)
    
    try:
        value = Variable.get(var_name, default_var=None)
        if value is not None:
            return value.lower() == 'true'
    except:
        pass
    
    env_var = var_name.upper()
    env_value = os.getenv(env_var, str(default))
    return env_value.lower() == 'true'


def check_report(report_name: str, **context) -> str:
    """Branch function to check if report should be processed."""
    if is_report_enabled(report_name):
        return f'extract_{report_name}'
    return f'skip_{report_name}'


def run_extraction(report_name: str, report_config: Dict, **context):
    """Run the extraction for a specific report using the lightweight extractor."""
    return extract_report(report_name, report_config, **context)


# Create DAG
with DAG(
    'sftp_ingestion',
    default_args=default_args,
    description='Extract Excel reports from SFTP server (4 report types)',
    schedule_interval=get_schedule(),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['ingestion', 'sftp', 'files'],
) as dag:
    
    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end', trigger_rule='none_failed_min_one_success')
    log_completion = EmptyOperator(task_id='log_completion', trigger_rule='none_failed_min_one_success')
    
    for report_name, report_config in REPORTS.items():
        
        check_task = BranchPythonOperator(
            task_id=f'check_{report_name}',
            python_callable=check_report,
            op_kwargs={'report_name': report_name},
        )
        
        skip_task = EmptyOperator(task_id=f'skip_{report_name}')
        
        extract_task = PythonOperator(
            task_id=f'extract_{report_name}',
            python_callable=run_extraction,
            op_kwargs={'report_name': report_name, 'report_config': REPORTS[report_name]},
        )
        
        join_task = EmptyOperator(
            task_id=f'join_{report_name}',
            trigger_rule='none_failed_min_one_success',
        )
        
        start >> check_task
        check_task >> extract_task >> join_task >> end
        check_task >> skip_task >> join_task
    
    # Connect end to log_completion for downstream DAGs
    end >> log_completion
