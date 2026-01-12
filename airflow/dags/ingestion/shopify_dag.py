"""
Shopify Ingestion DAG
Configurable DAG for extracting data from Shopify API (44 entities)
Uses PythonOperator to run extraction logic directly
"""

import os
import sys
from datetime import datetime, timedelta
from typing import Dict

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable

# Default arguments
default_args = {
    'owner': 'dwh-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=6),
}

def get_schedule():
    try:
        return Variable.get('shopify_schedule', default_var=os.getenv('SHOPIFY_SCHEDULE', '0 7 * * *'))
    except:
        return os.getenv('SHOPIFY_SCHEDULE', '0 7 * * *')

# All 44 Shopify entities organized by module
ENTITIES = {
    # Discount Module (8 entities)
    'discount_allocation_discount_applications': {'module': 'discount', 'default_enabled': True},
    'discount_allocation_discount_codes': {'module': 'discount', 'default_enabled': True},
    'discount_allocations': {'module': 'discount', 'default_enabled': True},
    'discount_applications': {'module': 'discount', 'default_enabled': True},
    'discount_codes': {'module': 'discount', 'default_enabled': True},
    'discount_order_discount_code': {'module': 'discount', 'default_enabled': True},
    'order_discount_applications': {'module': 'discount', 'default_enabled': True},
    'orders_with_discount': {'module': 'discount', 'default_enabled': True},
    
    # Fulfillment Module (9 entities)
    'fulfillment_destination_location': {'module': 'fulfillment', 'default_enabled': True},
    'fulfillment_events': {'module': 'fulfillment', 'default_enabled': True},
    'fulfillment_line_items': {'module': 'fulfillment', 'default_enabled': True},
    'fulfillment_orders': {'module': 'fulfillment', 'default_enabled': True},
    'fulfillment_origin_address': {'module': 'fulfillment', 'default_enabled': True},
    'fulfillments': {'module': 'fulfillment', 'default_enabled': True},
    'shipping_lines': {'module': 'fulfillment', 'default_enabled': True},
    'tax_lines_shipping': {'module': 'fulfillment', 'default_enabled': True},
    'tracking_info': {'module': 'fulfillment', 'default_enabled': True},
    
    # Inventory Module (7 entities)
    'inventory_levels': {'module': 'inventory', 'default_enabled': True},
    'locations_list': {'module': 'inventory', 'default_enabled': True},
    'product_images': {'module': 'inventory', 'default_enabled': True},
    'product_variants': {'module': 'inventory', 'default_enabled': True},
    'products_list': {'module': 'inventory', 'default_enabled': True},
    'variant_inventory_item': {'module': 'inventory', 'default_enabled': True},
    'variant_presentment_prices': {'module': 'inventory', 'default_enabled': True},
    
    # Sales Module (13 entities)
    'billing_address': {'module': 'sales', 'default_enabled': True},
    'customer_addresses': {'module': 'sales', 'default_enabled': True},
    'customer_default_address': {'module': 'sales', 'default_enabled': True},
    'customers': {'module': 'sales', 'default_enabled': True},
    'line_items': {'module': 'sales', 'default_enabled': True},
    'order_note_attributes': {'module': 'sales', 'default_enabled': True},
    'orders': {'module': 'sales', 'default_enabled': True},
    'properties': {'module': 'sales', 'default_enabled': True},
    'refund_line_items': {'module': 'sales', 'default_enabled': True},
    'refunds': {'module': 'sales', 'default_enabled': True},
    'refunds_adjustments': {'module': 'sales', 'default_enabled': True},
    'shipping_address': {'module': 'sales', 'default_enabled': True},
    'tax_lines': {'module': 'sales', 'default_enabled': True},
    
    # Payment Module (5 entities)
    'payment_orders': {'module': 'payment', 'default_enabled': True},
    'payment_transactions': {'module': 'payment', 'default_enabled': True},
    'payment_transactions_receipts': {'module': 'payment', 'default_enabled': True},
    'refund_order_adjustments': {'module': 'payment', 'default_enabled': True},
    'refund_transactions': {'module': 'payment', 'default_enabled': True},
    
    # Price Module (2 entities)
    'price_list_prices': {'module': 'price', 'default_enabled': True},
    'price_ranges': {'module': 'price', 'default_enabled': True},
}


def is_entity_enabled(entity_name: str) -> bool:
    """Check if an entity is enabled via Airflow Variable or environment variable."""
    entity_config = ENTITIES.get(entity_name, {})
    default = entity_config.get('default_enabled', True)
    var_name = f"shopify_load_{entity_name}"
    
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
    if is_entity_enabled(entity_name):
        return f'extract_{entity_name}'
    return f'skip_{entity_name}'


def run_extraction(entity_name: str, **context):
    """Run the extraction for a specific entity."""
    spark_app_path = '/opt/spark/app'
    if spark_app_path not in sys.path:
        sys.path.insert(0, spark_app_path)
    
    try:
        from jobs.ingestion.api_connector import ShopifyConnector
        
        connector = ShopifyConnector()
        result = connector.extract(entity_name)
        print(f"Extraction completed for {entity_name}: {result}")
        return result
    except ImportError as e:
        print(f"Import error (expected if connector not fully implemented): {e}")
        print(f"Would extract {entity_name} from Shopify API")
        return {'status': 'skipped', 'reason': 'connector not available'}
    except Exception as e:
        print(f"Error extracting {entity_name}: {e}")
        raise


# Create DAG
with DAG(
    'shopify_ingestion',
    default_args=default_args,
    description='Extract data from Shopify API (44 entities)',
    schedule_interval=get_schedule(),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['ingestion', 'shopify', 'api'],
) as dag:
    
    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end', trigger_rule='none_failed_min_one_success')
    log_completion = EmptyOperator(task_id='log_completion', trigger_rule='none_failed_min_one_success')
    
    # Group entities by module for better visualization
    module_ends = {}
    
    for module in ['discount', 'fulfillment', 'inventory', 'sales', 'payment', 'price']:
        module_start = EmptyOperator(task_id=f'{module}_start')
        module_end = EmptyOperator(task_id=f'{module}_end', trigger_rule='none_failed_min_one_success')
        module_ends[module] = module_end
        
        start >> module_start
        
        module_entities = {k: v for k, v in ENTITIES.items() if v['module'] == module}
        
        for entity_name in module_entities.keys():
            check_task = BranchPythonOperator(
                task_id=f'check_{entity_name}',
                python_callable=check_entity,
                op_kwargs={'entity_name': entity_name},
            )
            
            skip_task = EmptyOperator(task_id=f'skip_{entity_name}')
            
            extract_task = PythonOperator(
                task_id=f'extract_{entity_name}',
                python_callable=run_extraction,
                op_kwargs={'entity_name': entity_name},
            )
            
            join_task = EmptyOperator(
                task_id=f'join_{entity_name}',
                trigger_rule='none_failed_min_one_success',
            )
            
            module_start >> check_task
            check_task >> extract_task >> join_task >> module_end
            check_task >> skip_task >> join_task
        
        module_end >> end
    
    # Connect end to log_completion for downstream DAGs
    end >> log_completion
