"""
Business Central Ingestion DAG
Configurable DAG for extracting data from Microsoft Business Central API
Uses lightweight extractor that saves to MinIO and PostgreSQL

Supports selecting specific APIs via:
1. DAG params when triggering manually (multi-select dropdown)
2. Airflow Variables for scheduled runs
"""

import os
import sys
from datetime import datetime, timedelta
from typing import Dict, List

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable
from airflow.models.param import Param

# Add utils path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from utils.bc_extractor import extract_entity

# Default arguments
default_args = {
    'owner': 'dwh-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=4),
}

# Get schedule from Variable or env
def get_schedule():
    try:
        return Variable.get('bc_schedule', default_var=os.getenv('BC_SCHEDULE', '0 6 * * *'))
    except:
        return os.getenv('BC_SCHEDULE', '0 6 * * *')

# Entity configurations with toggle support
ENTITIES = {
    'dimension_set_entries': {'enabled_var': 'bc_load_dimension_set_entries', 'default_enabled': True, 'endpoint': 'DimensionSetEntries', 'incremental': True},
    'inventory_test1': {'enabled_var': 'bc_load_inventory_test1', 'default_enabled': True, 'endpoint': 'InventoryTest1', 'incremental': False},
    # 'inventory_test2': {'enabled_var': 'bc_load_inventory_test2', 'default_enabled': True, 'endpoint': 'InventoryTest2', 'incremental': False},
    # 'item_cards': {'enabled_var': 'bc_load_item_cards', 'default_enabled': True, 'endpoint': 'ItemCards', 'incremental': False},
    # 'item_categories': {'enabled_var': 'bc_load_item_categories', 'default_enabled': True, 'endpoint': 'ItemCategories', 'incremental': False},
    # 'item_ledger_entries': {'enabled_var': 'bc_load_item_ledger_entries', 'default_enabled': True, 'endpoint': 'ItemLedgerEntries', 'incremental': True},
    # 'locations': {'enabled_var': 'bc_load_locations', 'default_enabled': True, 'endpoint': 'Locations', 'incremental': False},
    # 'pa_pbi_customers': {'enabled_var': 'bc_load_pa_pbi_customers', 'default_enabled': True, 'endpoint': 'PA_PBI_Customers', 'incremental': False},
    # 'pa_pbi_dimension_defaults': {'enabled_var': 'bc_load_pa_pbi_dimension_defaults', 'default_enabled': True, 'endpoint': 'PA_PBI_DimensionDefaults', 'incremental': False},
    # 'pa_pbi_purch_order_lne': {'enabled_var': 'bc_load_pa_pbi_purch_order_lne', 'default_enabled': True, 'endpoint': 'PA_PBI_PurchOrderLne', 'incremental': False},
    # 'pa_pbi_sales_credits_hdr': {'enabled_var': 'bc_load_pa_pbi_sales_credits_hdr', 'default_enabled': True, 'endpoint': 'PA_PBI_SalesCreditsHdr', 'incremental': True},
    # 'pa_pbi_sales_credits_lne': {'enabled_var': 'bc_load_pa_pbi_sales_credits_lne', 'default_enabled': True, 'endpoint': 'PA_PBI_SalesCreditsLne', 'incremental': True},
    # 'pa_pbi_sales_lines': {'enabled_var': 'bc_load_pa_pbi_sales_lines', 'default_enabled': True, 'endpoint': 'PA_PBI_SalesLines', 'incremental': False},
}


def is_entity_enabled(entity_name: str, selected_entities: List[str] = None) -> bool:
    """Check if an entity is enabled.
    
    Priority:
    1. If selected_entities is provided (from DAG params), use that
    2. Otherwise fall back to Airflow Variables / env vars
    """
    # If specific entities were selected via params, use that
    if selected_entities is not None:
        # Empty list means run all entities (default behavior)
        if not selected_entities:
            return True
        return entity_name in selected_entities
    
    # Fall back to Variable/env var check
    entity_config = ENTITIES.get(entity_name, {})
    var_name = entity_config.get('enabled_var', '')
    default = entity_config.get('default_enabled', True)
    
    try:
        value = Variable.get(var_name, default_var=None)
        if value is not None:
            return value.lower() == 'true'
    except:
        pass
    
    env_var = var_name.upper()
    env_value = os.getenv(env_var, str(default))
    return env_value.lower() == 'true'


def check_entity(entity_name: str, **context) -> str:
    """Branch function to check if entity should be processed."""
    # Get selected entities from DAG params
    params = context.get('params', {})
    selected_entities = params.get('selected_entities', None)
    
    if is_entity_enabled(entity_name, selected_entities):
        return f'extract_{entity_name}'
    return f'skip_{entity_name}'


def run_extraction(entity_name: str, entity_config: Dict, **context):
    """Run the extraction for a specific entity using the lightweight extractor."""
    return extract_entity(entity_name, entity_config, **context)


# Create DAG
with DAG(
    'business_central_ingestion',
    default_args=default_args,
    description='Extract data from Microsoft Business Central API',
    schedule_interval=get_schedule(),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['ingestion', 'business_central', 'api'],
    params={
        'selected_entities': Param(
            default=['dimension_set_entries', 'inventory_test1'],
            type='array',
            title='Select APIs to Ingest',
            description='Choose which BC entities to ingest. Leave empty to run ALL entities. Select specific ones to run only those.',
            items={
                'type': 'string',
                'enum': list(ENTITIES.keys()),
            },
        ),
    },
    render_template_as_native_obj=True,
) as dag:
    
    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end', trigger_rule='none_failed_min_one_success')
    
    spark_process = BashOperator(
        task_id='spark_incremental_load',
        bash_command="""
        docker exec dwh-spark-master /opt/spark/bin/spark-submit \
            --master spark://spark-master:7077 \
            --deploy-mode client \
            --executor-memory 2g \
            --executor-cores 2 \
            --total-executor-cores 4 \
            --conf spark.sql.adaptive.enabled=true \
            --packages org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0 \
            /opt/spark/app/jobs/bc_incremental_ingestion.py
        """,
        trigger_rule='none_failed_min_one_success',
    )
    
    log_completion = EmptyOperator(task_id='log_completion', trigger_rule='none_failed_min_one_success')
    
    for entity_name in ENTITIES.keys():
        
        check_task = BranchPythonOperator(
            task_id=f'check_{entity_name}',
            python_callable=check_entity,
            op_kwargs={'entity_name': entity_name},
        )
        
        skip_task = EmptyOperator(task_id=f'skip_{entity_name}')
        
        extract_task = PythonOperator(
            task_id=f'extract_{entity_name}',
            python_callable=run_extraction,
            op_kwargs={'entity_name': entity_name, 'entity_config': ENTITIES[entity_name]},
        )
        
        join_task = EmptyOperator(
            task_id=f'join_{entity_name}',
            trigger_rule='none_failed_min_one_success',
        )
        
        start >> check_task
        check_task >> extract_task >> join_task >> end
        check_task >> skip_task >> join_task
    
    # Flow: Extract → Spark Fast Loading → Log Completion
    end >> spark_process >> log_completion
