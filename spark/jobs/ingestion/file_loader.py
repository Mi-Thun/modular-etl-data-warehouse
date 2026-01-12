"""
SFTP File Loader for Spark Jobs
Handles downloading and processing files from SFTP server
"""

import os
import re
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Generator, Any

import paramiko
import pandas as pd
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DecimalType, DateType

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SFTPConnector:
    """Connector for SFTP-based data sources"""
    
    # Report file configurations
    REPORT_CONFIGS = {
        'order_report': {
            'file_prefix': 'order_table',
            'columns': {
                'product_title': ('Product Title', StringType()),
                'product_type': ('Product Type', StringType()),
                'date': ('Date', DateType()),
                'order_id': ('Order ID', StringType()),
                'pos_location_name': ('POS Location Name', StringType()),
                'shipping_zip': ('Shipping Zip', StringType()),
                'shipping_country': ('Shipping Country', StringType()),
                'shipping_state_code': ('Shipping State Code', StringType()),
                'sales_channel': ('Sales Channel', StringType()),
                'shop_domain': ('Shop Domain', StringType()),
                'total_sales': ('Total Sales', DecimalType(18, 4)),
                'ordered_quantity': ('Ordered Quantity', IntegerType()),
            }
        },
        'sales_report': {
            'file_prefix': 'sales_table',
            'columns': {
                'product_title': ('Product Title', StringType()),
                'product_type': ('Product Type', StringType()),
                'date': ('Date', DateType()),
                'month': ('Month', StringType()),
                'shop_name': ('Shop Name', StringType()),
                'total_sales': ('Total Sales', DecimalType(18, 4)),
                'ordered_quantity': ('Ordered Quantity', IntegerType()),
            }
        },
        'velocity_report': {
            'file_prefix': 'velocity_table',
            'columns': {
                'product_title': ('Product Title', StringType()),
                'product_status': ('Product Status', StringType()),
                'inventory_quantity': ('Inventory Quantity', IntegerType()),
                'product_id': ('Product ID', StringType()),
                'shop_name': ('Shop Name', StringType()),
            }
        },
        'sales_by_country_report': {
            'file_prefix': 'sales_report_by_country',
            'columns': {
                'product_title': ('Product Title', StringType()),
                'product_vendor': ('Product Vendor', StringType()),
                'net_quantity': ('Net Quantity', IntegerType()),
                'gross_sales': ('Gross Sales', DecimalType(18, 4)),
                'discount': ('Discount', DecimalType(18, 4)),
                'returns': ('Returns', DecimalType(18, 4)),
                'net_sales': ('Net Sales', DecimalType(18, 4)),
                'tax': ('Tax', DecimalType(18, 4)),
                'total_sales': ('Total Sales', DecimalType(18, 4)),
                'product_type': ('Product Type', StringType()),
                'date': ('Date', DateType()),
                'transaction_date': ('Transaction Date', DateType()),
                'order_updated_date': ('Order Updated Date', DateType()),
                'order_id': ('Order ID', StringType()),
                'ordered_quantity': ('Ordered Quantity', IntegerType()),
                'fulfillable_quantity': ('Fulfillable Quantity', IntegerType()),
                'returned_quantity': ('Returned Quantity', IntegerType()),
                'track_quantity': ('Track Quantity', StringType()),
                'inventory_quantity': ('Inventory Quantity', IntegerType()),
                'restock_quantity': ('Restock Quantity', IntegerType()),
                'discount_code_1': ('Discount Code 1', StringType()),
                'pos_location_name': ('POS Location Name', StringType()),
                'staff_name': ('Staff name', StringType()),
                'variant_sku': ('Variant SKU', StringType()),
                'billing_country': ('Billing Country', StringType()),
                'billing_zip': ('Billing Zip', StringType()),
                'billing_city': ('Billing City', StringType()),
                'billing_province': ('Billing Province', StringType()),
                'variant_title': ('Variant Title', StringType()),
                'fulfillment_date': ('Fulfillment Date', DateType()),
                'shop_name': ('Shop Name', StringType()),
            }
        }
    }
    
    def __init__(self, spark: SparkSession, config: Dict[str, Any]):
        self.spark = spark
        self.config = config
        self.source_name = "sftp"
        self.zone = config.get('zone', 'USA')
        
        # SFTP Configuration
        self.host = os.environ.get('FTP_HOST', config.get('host', ''))
        self.port = int(os.environ.get('FTP_PORT', config.get('port', 22)))
        self.username = os.environ.get('FTP_USERNAME', config.get('username', ''))
        self.password = os.environ.get('FTP_PASSWORD', config.get('password', ''))
        self.base_path = os.environ.get('FTP_BASE_PATH', config.get('base_path', '/upload'))
        
        # MinIO configuration
        self.minio_endpoint = os.environ.get('MINIO_ENDPOINT', 'http://minio:9000')
        self.minio_access_key = os.environ.get('MINIO_ACCESS_KEY', 'admin')
        self.minio_secret_key = os.environ.get('MINIO_SECRET_KEY', 'admin123456')
        
        # Configure Spark for S3/MinIO
        self._configure_spark_s3()
        
        # Local temp directory
        self.local_temp_dir = '/tmp/sftp_files'
        os.makedirs(self.local_temp_dir, exist_ok=True)
    
    def _configure_spark_s3(self):
        """Configure Spark session for S3/MinIO access"""
        hadoop_conf = self.spark._jsc.hadoopConfiguration()
        hadoop_conf.set("fs.s3a.endpoint", self.minio_endpoint)
        hadoop_conf.set("fs.s3a.access.key", self.minio_access_key)
        hadoop_conf.set("fs.s3a.secret.key", self.minio_secret_key)
        hadoop_conf.set("fs.s3a.path.style.access", "true")
        hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    
    def _connect(self) -> tuple:
        """Establish SFTP connection"""
        try:
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            client.connect(
                hostname=self.host,
                port=self.port,
                username=self.username,
                password=self.password
            )
            sftp = client.open_sftp()
            logger.info(f"Connected to SFTP server: {self.host}")
            return client, sftp
        except Exception as e:
            logger.error(f"Failed to connect to SFTP: {str(e)}")
            raise
    
    def _find_file(self, sftp, prefix: str, date_str: str) -> Optional[str]:
        """Find file matching prefix and date pattern"""
        try:
            files = sftp.listdir(self.base_path)
            matched = [f for f in files if f.startswith(prefix) and date_str in f]
            if matched:
                return matched[0]
            return None
        except Exception as e:
            logger.error(f"Error listing SFTP directory: {str(e)}")
            return None
    
    def _download_file(self, sftp, remote_filename: str) -> str:
        """Download file from SFTP to local temp directory"""
        remote_path = f"{self.base_path}/{remote_filename}"
        local_path = f"{self.local_temp_dir}/{remote_filename}"
        
        try:
            sftp.get(remote_path, local_path)
            logger.info(f"Downloaded: {remote_path} -> {local_path}")
            return local_path
        except Exception as e:
            logger.error(f"Failed to download {remote_path}: {str(e)}")
            raise
    
    @staticmethod
    def _clean_numeric(val) -> float:
        """Clean numeric value"""
        try:
            val = str(val).replace(',', '').strip()
            if val and val.lower() not in ['nan', 'nat', '']:
                return float(val)
            return 0.0
        except Exception:
            return 0.0
    
    @staticmethod
    def _clean_date(val) -> Optional[str]:
        """Clean date value"""
        val = str(val) if val else ''
        if val and not re.search(r'[a-zA-Z]', val) and val.lower() not in ['nan', 'nat']:
            return val
        return None
    
    def _process_excel(self, file_path: str, chunk_size: int = 30000) -> Generator[pd.DataFrame, None, None]:
        """Process Excel file in chunks"""
        try:
            # Convert Excel to CSV for chunked processing
            csv_path = file_path.replace('.xlsx', '.csv').replace('.xls', '.csv')
            df = pd.read_excel(file_path)
            df.to_csv(csv_path, index=False)
            
            # Read CSV in chunks
            for chunk in pd.read_csv(csv_path, chunksize=chunk_size):
                yield chunk
                
        except Exception as e:
            logger.error(f"Error processing Excel file {file_path}: {str(e)}")
            raise
    
    def fetch_data(
        self, 
        entity: str, 
        extract_date: Optional[str] = None,
        date_range: Optional[List[str]] = None,
        **kwargs
    ) -> Generator[List[Dict], None, None]:
        """Fetch data from SFTP for a specific entity"""
        
        if entity not in self.REPORT_CONFIGS:
            logger.error(f"Unknown entity: {entity}")
            yield []
            return
        
        config = self.REPORT_CONFIGS[entity]
        file_prefix = config['file_prefix']
        
        # Determine date(s) to process
        if date_range:
            dates = date_range
        elif extract_date:
            dates = [extract_date]
        else:
            dates = [datetime.now().strftime('%m%d%y')]
        
        client, sftp = None, None
        
        try:
            client, sftp = self._connect()
            
            for date_str in dates:
                # Find file for this date
                filename = self._find_file(sftp, file_prefix, date_str)
                
                if not filename:
                    logger.warning(f"No file found for {entity} with date {date_str}")
                    continue
                
                if not filename.endswith(('.xls', '.xlsx')):
                    logger.warning(f"File {filename} is not an Excel file")
                    continue
                
                # Download and process file
                local_path = self._download_file(sftp, filename)
                
                for chunk in self._process_excel(local_path):
                    data = []
                    
                    for _, row in chunk.iterrows():
                        record = {}
                        
                        for field_name, (excel_col, _) in config['columns'].items():
                            val = row.get(excel_col, '')
                            
                            # Clean based on field type
                            if 'date' in field_name.lower():
                                record[field_name] = self._clean_date(val)
                            elif any(x in field_name for x in ['quantity', 'sales', 'price', 'discount', 'tax']):
                                record[field_name] = self._clean_numeric(val)
                            else:
                                record[field_name] = str(val) if pd.notna(val) else None
                        
                        # Add metadata
                        record['extract_date'] = date_str
                        record['_source'] = self.source_name
                        record['_entity'] = entity
                        record['_zone'] = self.zone
                        record['_extracted_at'] = datetime.now().isoformat()
                        
                        data.append(record)
                    
                    yield data
                    logger.info(f"Processed {len(data)} records from {filename}")
                
        except Exception as e:
            logger.error(f"Error fetching SFTP data for {entity}: {str(e)}")
            yield []
            
        finally:
            if sftp:
                sftp.close()
            if client:
                client.close()
    
    def save_to_minio(self, data: List[Dict], entity: str, bucket: str = "raw"):
        """Save data to MinIO as parquet"""
        if not data:
            logger.warning(f"No data to save for entity: {entity}")
            return
        
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        path = f"s3a://{bucket}/{self.source_name}/{entity}/{timestamp}"
        
        # Convert to DataFrame and save
        df = self.spark.createDataFrame(data)
        df.write.mode("overwrite").parquet(path)
        
        logger.info(f"Saved {len(data)} records to {path}")
        return path
    
    def save_to_postgres(self, df: DataFrame, table: str, schema: str = "staging", mode: str = "append"):
        """Save DataFrame to PostgreSQL"""
        postgres_url = f"jdbc:postgresql://{os.environ.get('POSTGRES_HOST', 'postgres')}:{os.environ.get('POSTGRES_PORT', '5432')}/{os.environ.get('POSTGRES_DB', 'dwh')}"
        
        df.write \
            .format("jdbc") \
            .option("url", postgres_url) \
            .option("dbtable", f"{schema}.{table}") \
            .option("user", os.environ.get('POSTGRES_USER', 'dwh')) \
            .option("password", os.environ.get('POSTGRES_PASSWORD', 'dwh123')) \
            .option("driver", "org.postgresql.Driver") \
            .mode(mode) \
            .save()
        
        logger.info(f"Saved data to PostgreSQL table: {schema}.{table}")
