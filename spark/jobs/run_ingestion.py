"""
Spark Ingestion Job Entry Point
Orchestrates data extraction from various sources
"""

import os
import sys
import json
import logging
import argparse
from datetime import datetime
from typing import Dict, Any, Optional

from pyspark.sql import SparkSession

# Add the parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestion.api_connector import BusinessCentralConnector, ShopifyConnector, get_connector
from ingestion.file_loader import SFTPConnector

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def create_spark_session(app_name: str = "DWH-Ingestion") -> SparkSession:
    """Create and configure Spark session"""
    
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0") \
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT', 'http://minio:9000')) \
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ACCESS_KEY', 'admin')) \
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_SECRET_KEY', 'admin123456')) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_business_central_ingestion(
    spark: SparkSession,
    entities: Optional[list] = None,
    zone: str = "USA"
) -> Dict[str, Any]:
    """Run Business Central data ingestion"""
    
    logger.info("Starting Business Central ingestion...")
    
    config = {
        'source_name': 'business_central',
        'zone': zone,
        'timeout_connect': 180,
        'timeout_read': 300,
    }
    
    connector = BusinessCentralConnector(spark, config)
    
    # All BC entities with their configurations
    all_entities = {
        'dimension_set_entries': {'endpoint': 'DimensionSetEntries', 'key_field': 'Dimension_Set_ID', 'incremental': False},
        'inventory_test1': {'endpoint': 'InventoryTest1', 'key_field': 'Entry_No', 'incremental': False},
        'inventory_test2': {'endpoint': 'InventoryTest2', 'key_field': 'Entry_No', 'incremental': False},
        'item_cards': {'endpoint': 'ItemCards', 'key_field': 'No', 'incremental': False},
        'item_categories': {'endpoint': 'ItemCategories', 'key_field': 'Code', 'incremental': False},
        'item_ledger_entries': {'endpoint': 'ItemLedgerEntries', 'key_field': 'Entry_No', 'incremental': True, 'incremental_field': 'Entry_No'},
        'locations': {'endpoint': 'Locations', 'key_field': 'Code', 'incremental': False},
        'pa_pbi_customers': {'endpoint': 'PA_PBI_Customers', 'key_field': 'No', 'incremental': False},
        'pa_pbi_dimension_defaults': {'endpoint': 'PA_PBI_DimensionDefaults', 'key_field': 'No', 'incremental': False},
        'pa_pbi_purch_order_lne': {'endpoint': 'PA_PBI_PurchOrderLne', 'key_field': 'Document_No', 'incremental': False},
        'pa_pbi_sales_credits_hdr': {'endpoint': 'PA_PBI_SalesCreditsHdr', 'key_field': 'Document_No', 'incremental': True, 'incremental_field': 'Document_No'},
        'pa_pbi_sales_credits_lne': {'endpoint': 'PA_PBI_SalesCreditsLne', 'key_field': 'Document_No', 'incremental': True, 'incremental_field': 'Document_No'},
        'pa_pbi_sales_lines': {'endpoint': 'PA_PBI_SalesLines', 'key_field': 'Document_No', 'incremental': False},
    }
    
    # Filter entities if specified
    if entities:
        all_entities = {k: v for k, v in all_entities.items() if k in entities}
    
    results = {}
    
    for entity_name, entity_config in all_entities.items():
        # Check if entity is enabled via environment variable
        env_key = f"BC_LOAD_{entity_name.upper()}"
        if os.environ.get(env_key, 'true').lower() != 'true':
            logger.info(f"Skipping {entity_name} - disabled via {env_key}")
            continue
        
        try:
            logger.info(f"Fetching {entity_name}...")
            total_records = 0
            all_data = []
            
            for batch in connector.fetch_data(entity_name, **entity_config):
                all_data.extend(batch)
                total_records += len(batch)
            
            if all_data:
                # Save to MinIO
                path = connector.save_to_minio(all_data, entity_name)
                results[entity_name] = {
                    'status': 'success',
                    'records': total_records,
                    'path': path
                }
            else:
                results[entity_name] = {
                    'status': 'empty',
                    'records': 0
                }
            
            logger.info(f"Completed {entity_name}: {total_records} records")
            
        except Exception as e:
            logger.error(f"Error processing {entity_name}: {str(e)}")
            results[entity_name] = {
                'status': 'error',
                'error': str(e)
            }
    
    return results


def run_shopify_ingestion(
    spark: SparkSession,
    entities: Optional[list] = None,
    zone: str = "USA"
) -> Dict[str, Any]:
    """Run Shopify data ingestion"""
    
    logger.info("Starting Shopify ingestion...")
    
    config = {
        'source_name': 'shopify',
        'zone': zone,
        'timeout_connect': 120,
        'timeout_read': 120,
    }
    
    connector = ShopifyConnector(spark, config)
    
    # All Shopify entities
    all_entities = {
        # Discount module
        'discount_codes_combines_with': {'endpoint': 'DiscountCodesCombinesWith', 'module': 'discount'},
        'discount_order_list': {'endpoint': 'DiscountOrders', 'module': 'discount'},
        'discount_application_list': {'endpoint': 'DiscountApplications', 'module': 'discount'},
        'discount_code_list': {'endpoint': 'DiscountCodes', 'module': 'discount'},
        'order_fulfillment_list': {'endpoint': 'OrderFulfillments', 'module': 'discount'},
        'order_fulfillment_location_list': {'endpoint': 'OrderFulfillmentLocations', 'module': 'discount'},
        'order_line_item_list': {'endpoint': 'OrderLineItems', 'module': 'discount'},
        'discount_code_total_sales_list': {'endpoint': 'DiscountCodeTotalSales', 'module': 'discount'},
        
        # Fulfillment module
        'fulfillment_order_fulfillment_list': {'endpoint': 'FulfillmentOrderFulfillments', 'module': 'fulfillment'},
        'orders_fulfillment_location_list': {'endpoint': 'OrdersFulfillmentLocations', 'module': 'fulfillment'},
        'orders_fulfillment_orders_list': {'endpoint': 'OrdersFulfillmentOrders', 'module': 'fulfillment'},
        'orders_fulfillment_service_list': {'endpoint': 'OrdersFulfillmentServices', 'module': 'fulfillment'},
        'fulfillment_orders_line_items_list': {'endpoint': 'FulfillmentOrdersLineItems', 'module': 'fulfillment'},
        'orders_fulfillments_list': {'endpoint': 'OrdersFulfillments', 'module': 'fulfillment'},
        'orders_line_items_list': {'endpoint': 'OrdersLineItems', 'module': 'fulfillment'},
        'fulfillment_orders_list': {'endpoint': 'FulfillmentOrders', 'module': 'fulfillment'},
        'orders_fulfillments_tracking_info_list': {'endpoint': 'OrdersFulfillmentsTrackingInfo', 'module': 'fulfillment'},
        
        # Inventory module
        'inventory_items_list': {'endpoint': 'InventoryItems', 'module': 'inventory'},
        'inventory_item_level_list': {'endpoint': 'InventoryItemLevels', 'module': 'inventory'},
        'inventory_items_inventory_levels_location_list': {'endpoint': 'InventoryItemsInventoryLevelsLocation', 'module': 'inventory'},
        'inventory_items_inventory_levels_quantities_list': {'endpoint': 'InventoryItemsInventoryLevelsQuantities', 'module': 'inventory'},
        'products_list': {'endpoint': 'Products', 'module': 'inventory'},
        'product_variants_list': {'endpoint': 'ProductVariants', 'module': 'inventory'},
        'product_variants_fulfillment_service_location_list': {'endpoint': 'ProductVariantsFulfillmentServiceLocation', 'module': 'inventory'},
        
        # Sales module
        'orders_billing_address_list': {'endpoint': 'OrdersBillingAddress', 'module': 'sales'},
        'orders_channel_information_channel_definition_list': {'endpoint': 'OrdersChannelInformationChannelDefinition', 'module': 'sales'},
        'orders_channel_information_list': {'endpoint': 'OrdersChannelInformation', 'module': 'sales'},
        'orders_line_items_discounted_unit_price_set_list': {'endpoint': 'OrdersLineItemsDiscountedUnitPriceSet', 'module': 'sales'},
        'draft_orders_order_list': {'endpoint': 'DraftOrdersOrder', 'module': 'sales'},
        'orders_fulfillments_location_list': {'endpoint': 'OrdersFulfillmentsLocation', 'module': 'sales'},
        'sales_orders_line_items_list': {'endpoint': 'SalesOrdersLineItems', 'module': 'sales'},
        'sales_orders_fulfillments_list': {'endpoint': 'SalesOrdersFulfillments', 'module': 'sales'},
        'sales_orders_list': {'endpoint': 'SalesOrders', 'module': 'sales'},
        'orders_line_items_original_unit_price_set_list': {'endpoint': 'OrdersLineItemsOriginalUnitPriceSet', 'module': 'sales'},
        'orders_current_total_price_set_list': {'endpoint': 'OrdersCurrentTotalPriceSet', 'module': 'sales'},
        'orders_shipping_address_list': {'endpoint': 'OrdersShippingAddress', 'module': 'sales'},
        'orders_line_items_total_discount_set_list': {'endpoint': 'OrdersLineItemsTotalDiscountSet', 'module': 'sales'},
        
        # Payment module
        'payment_order_line_item_list': {'endpoint': 'PaymentOrderLineItems', 'module': 'payment', 'guid': os.environ.get('SHOPIFY_GUID_PAYMENT', '')},
        'payment_order_list': {'endpoint': 'PaymentOrders', 'module': 'payment', 'guid': os.environ.get('SHOPIFY_GUID_PAYMENT', '')},
        'payment_order_transaction_list': {'endpoint': 'PaymentOrderTransactions', 'module': 'payment', 'guid': os.environ.get('SHOPIFY_GUID_PAYMENT', '')},
        'payment_product_list': {'endpoint': 'PaymentProducts', 'module': 'payment', 'guid': os.environ.get('SHOPIFY_GUID_PAYMENT', '')},
        'payment_transaction_list': {'endpoint': 'PaymentTransactions', 'module': 'payment', 'guid': os.environ.get('SHOPIFY_GUID_PAYMENT', '')},
        
        # Price module
        'price_inventory_price_range_list': {'endpoint': 'PriceInventoryPriceRange', 'module': 'price'},
        'price_product_list': {'endpoint': 'PriceProducts', 'module': 'price'},
    }
    
    # Filter entities if specified
    if entities:
        all_entities = {k: v for k, v in all_entities.items() if k in entities}
    
    results = {}
    
    for entity_name, entity_config in all_entities.items():
        # Check if entity is enabled via environment variable
        env_key = f"SHOPIFY_LOAD_{entity_name.upper()}"
        if os.environ.get(env_key, 'true').lower() != 'true':
            logger.info(f"Skipping {entity_name} - disabled via {env_key}")
            continue
        
        try:
            logger.info(f"Fetching {entity_name}...")
            total_records = 0
            all_data = []
            
            for batch in connector.fetch_data(entity_name, **entity_config):
                all_data.extend(batch)
                total_records += len(batch)
            
            if all_data:
                path = connector.save_to_minio(all_data, entity_name)
                results[entity_name] = {
                    'status': 'success',
                    'records': total_records,
                    'path': path
                }
            else:
                results[entity_name] = {
                    'status': 'empty',
                    'records': 0
                }
            
            logger.info(f"Completed {entity_name}: {total_records} records")
            
        except Exception as e:
            logger.error(f"Error processing {entity_name}: {str(e)}")
            results[entity_name] = {
                'status': 'error',
                'error': str(e)
            }
    
    return results


def run_sftp_ingestion(
    spark: SparkSession,
    entities: Optional[list] = None,
    extract_date: Optional[str] = None,
    zone: str = "USA"
) -> Dict[str, Any]:
    """Run SFTP reports ingestion"""
    
    logger.info("Starting SFTP ingestion...")
    
    config = {
        'source_name': 'sftp',
        'zone': zone,
    }
    
    connector = SFTPConnector(spark, config)
    
    # All SFTP entities
    all_entities = ['order_report', 'sales_report', 'velocity_report', 'sales_by_country_report']
    
    # Filter entities if specified
    if entities:
        all_entities = [e for e in all_entities if e in entities]
    
    results = {}
    
    for entity_name in all_entities:
        # Check if entity is enabled via environment variable
        env_key = f"SFTP_LOAD_{entity_name.upper()}"
        if os.environ.get(env_key, 'true').lower() != 'true':
            logger.info(f"Skipping {entity_name} - disabled via {env_key}")
            continue
        
        try:
            logger.info(f"Fetching {entity_name}...")
            total_records = 0
            all_data = []
            
            for batch in connector.fetch_data(entity_name, extract_date=extract_date):
                all_data.extend(batch)
                total_records += len(batch)
            
            if all_data:
                path = connector.save_to_minio(all_data, entity_name)
                results[entity_name] = {
                    'status': 'success',
                    'records': total_records,
                    'path': path
                }
            else:
                results[entity_name] = {
                    'status': 'empty',
                    'records': 0
                }
            
            logger.info(f"Completed {entity_name}: {total_records} records")
            
        except Exception as e:
            logger.error(f"Error processing {entity_name}: {str(e)}")
            results[entity_name] = {
                'status': 'error',
                'error': str(e)
            }
    
    return results


def main():
    """Main entry point for Spark ingestion job"""
    
    parser = argparse.ArgumentParser(description='DWH Data Ingestion Job')
    parser.add_argument('--source', required=True, choices=['business_central', 'shopify', 'sftp', 'all'],
                       help='Data source to ingest from')
    parser.add_argument('--entities', nargs='*', help='Specific entities to process (optional)')
    parser.add_argument('--zone', default='USA', help='Zone/region for data extraction')
    parser.add_argument('--extract-date', help='Extract date for SFTP (format: MMDDYY)')
    
    args = parser.parse_args()
    
    logger.info(f"Starting ingestion for source: {args.source}")
    logger.info(f"Entities: {args.entities or 'all'}")
    logger.info(f"Zone: {args.zone}")
    
    # Create Spark session
    spark = create_spark_session(f"DWH-Ingestion-{args.source}")
    
    try:
        results = {}
        
        if args.source in ['business_central', 'all']:
            if os.environ.get('BC_ENABLED', 'true').lower() == 'true':
                results['business_central'] = run_business_central_ingestion(
                    spark, args.entities, args.zone
                )
        
        if args.source in ['shopify', 'all']:
            if os.environ.get('SHOPIFY_ENABLED', 'true').lower() == 'true':
                results['shopify'] = run_shopify_ingestion(
                    spark, args.entities, args.zone
                )
        
        if args.source in ['sftp', 'all']:
            if os.environ.get('SFTP_ENABLED', 'true').lower() == 'true':
                results['sftp'] = run_sftp_ingestion(
                    spark, args.entities, args.extract_date, args.zone
                )
        
        # Print summary
        logger.info("=" * 60)
        logger.info("INGESTION SUMMARY")
        logger.info("=" * 60)
        print(json.dumps(results, indent=2))
        
    except Exception as e:
        logger.error(f"Ingestion failed: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
