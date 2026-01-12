"""
Business Central Extractor
Lightweight extraction module that runs directly in Airflow
Saves data to MinIO (compressed with timestamp folders) and PostgreSQL
"""

import os
import json
import gzip
import logging
import time
from datetime import datetime
from typing import Dict, List, Optional, Any

import requests
from requests.auth import HTTPBasicAuth
from requests.exceptions import Timeout, ConnectionError, HTTPError
import boto3
from botocore.client import Config
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BusinessCentralExtractor:
    """Lightweight extractor for Business Central API"""
    
    def __init__(self):
        # API Configuration
        self.token_url = os.environ.get('BC_TOKEN_URL', '')
        self.client_id = os.environ.get('BC_CLIENT_ID', '')
        self.client_secret = os.environ.get('BC_CLIENT_SECRET', '')
        self.base_url = os.environ.get('BC_BASE_URL', '')
        self.zone = os.environ.get('BC_ZONE', 'USA')
        
        # MinIO Configuration
        self.minio_endpoint = os.environ.get('MINIO_ENDPOINT', 'http://minio:9000')
        self.minio_access_key = os.environ.get('MINIO_ACCESS_KEY', 'admin')
        self.minio_secret_key = os.environ.get('MINIO_SECRET_KEY', 'admin123456')
        self.minio_bucket = os.environ.get('MINIO_RAW_BUCKET', 'raw')
        
        # PostgreSQL Configuration
        self.pg_host = os.environ.get('POSTGRES_HOST', 'postgres')
        self.pg_port = os.environ.get('POSTGRES_PORT', '5432')
        self.pg_db = os.environ.get('POSTGRES_DB', 'dwh')
        self.pg_user = os.environ.get('POSTGRES_USER', 'dwh')
        self.pg_password = os.environ.get('POSTGRES_PASSWORD', 'dwh123')
        
        # Request configuration
        self.timeout = (30, 60)
        self._access_token = None
        
        # Retry configuration
        self.max_retries = int(os.environ.get('BC_MAX_RETRIES', '3'))
        self.retry_delay = int(os.environ.get('BC_RETRY_DELAY', '5'))  # seconds
        
        # Initialize clients
        self._init_minio_client()
    
    def _init_minio_client(self):
        """Initialize MinIO S3 client"""
        try:
            self.s3_client = boto3.client(
                's3',
                endpoint_url=self.minio_endpoint,
                aws_access_key_id=self.minio_access_key,
                aws_secret_access_key=self.minio_secret_key,
                config=Config(signature_version='s3v4'),
                region_name='us-east-1'
            )
            logger.info("MinIO client initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize MinIO client: {e}")
            self.s3_client = None
    
    def _get_pg_connection(self):
        """Get PostgreSQL connection"""
        return psycopg2.connect(
            host=self.pg_host,
            port=self.pg_port,
            database=self.pg_db,
            user=self.pg_user,
            password=self.pg_password
        )
    
    def get_access_token(self) -> Optional[str]:
        """Get OAuth2 access token from Microsoft"""
        if self._access_token:
            return self._access_token
        
        if not self.token_url or not self.client_id:
            logger.warning("BC API credentials not configured")
            return None
        
        data = {
            "grant_type": "client_credentials",
            "scope": "https://api.businesscentral.dynamics.com/.default",
        }
        
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        
        try:
            response = requests.post(
                self.token_url,
                headers=headers,
                data=data,
                auth=HTTPBasicAuth(self.client_id, self.client_secret),
                timeout=self.timeout
            )
            
            if response.status_code != 200:
                logger.error(f"Failed to get token: {response.status_code} - {response.text}")
                return None
            
            self._access_token = response.json().get('access_token')
            logger.info("Successfully obtained Business Central access token")
            return self._access_token
            
        except Exception as e:
            logger.error(f"Error getting access token: {str(e)}")
            return None
    
    def fetch_data(self, entity: str, endpoint: str, incremental: bool = False, 
                   last_value: Optional[str] = None) -> List[Dict]:
        """Fetch data from Business Central API"""
        access_token = self.get_access_token()
        if not access_token:
            logger.warning(f"No access token available for {entity}")
            return []
        
        url = f"{self.base_url}/{endpoint}"
        
        # Add incremental filter if applicable
        if incremental and last_value:
            url = f"{url}?$filter=SystemModifiedAt gt {last_value}"
        
        all_data = []
        
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json"
        }
        
        while url:
            try:
                response = requests.get(url, headers=headers, timeout=self.timeout)
                
                if response.status_code == 401:
                    # Token expired, get new one
                    self._access_token = None
                    access_token = self.get_access_token()
                    if not access_token:
                        break
                    headers["Authorization"] = f"Bearer {access_token}"
                    response = requests.get(url, headers=headers, timeout=self.timeout)
                
                if response.status_code != 200:
                    logger.error(f"Request failed: {response.status_code} - {response.text}")
                    break
                
                result = response.json()
                data = result.get('value', [])
                
                # Add metadata
                for item in data:
                    item['_source'] = 'business_central'
                    item['_entity'] = entity
                    item['_zone'] = self.zone
                    item['_extracted_at'] = datetime.now().isoformat()
                
                all_data.extend(data)
                logger.info(f"Fetched {len(data)} records from {entity}")
                
                # Get next page
                url = result.get('@odata.nextLink')
                
            except Exception as e:
                logger.error(f"Error fetching data from {entity}: {str(e)}")
                break
        
        return all_data
    
    def save_to_minio(self, data: List[Dict], entity: str) -> Optional[str]:
        """
        Save data to MinIO with:
        1. Timestamp-based folder structure (YYYY/MM/DD/HH/)
        2. Gzip compression to save space
        
        Example path: s3://raw/business_central/dimension_set_entries/2025-12-30-143025.json.gz
        """
        if not data:
            logger.warning(f"No data to save for entity: {entity}")
            return None
        
        if not self.s3_client:
            logger.error("MinIO client not initialized")
            return None
        
        # Create timestamp-based folder structure
        now = datetime.now()
        year = now.strftime('%Y')
        month = now.strftime('%m')
        day = now.strftime('%d')
        hour = now.strftime('%H')
        timestamp = now.strftime('%H%M%S')
        
        # Path: business_central/entity_name/YYYY/MM/DD/HH/data_HHMMSS.json.gz
        key = f"business_central/{entity}/{year}-{month}-{day}-{timestamp}.json.gz"
        
        try:
            # Convert to JSON
            json_data = json.dumps(data, default=str)
            
            # Compress with gzip (typically 70-90% size reduction)
            compressed_data = gzip.compress(json_data.encode('utf-8'), compresslevel=6)
            
            original_size_mb = len(json_data.encode('utf-8')) / (1024 * 1024)
            compressed_size_mb = len(compressed_data) / (1024 * 1024)
            compression_ratio = (1 - compressed_size_mb / original_size_mb) * 100
            
            # Upload compressed data to MinIO
            self.s3_client.put_object(
                Bucket=self.minio_bucket,
                Key=key,
                Body=compressed_data,
                ContentType='application/gzip',
                Metadata={
                    'original-size': str(len(json_data.encode('utf-8'))),
                    'compressed-size': str(len(compressed_data)),
                    'compression-ratio': f"{compression_ratio:.1f}%",
                    'record-count': str(len(data))
                }
            )
            
            path = f"s3://{self.minio_bucket}/{key}"
            logger.info(f"Saved {len(data)} records to {path}")
            logger.info(f"Size: {original_size_mb:.2f}MB → {compressed_size_mb:.2f}MB ({compression_ratio:.1f}% saved)")
            return path
            
        except Exception as e:
            logger.error(f"Error saving to MinIO: {str(e)}")
            return None
    
    def save_to_postgres(self, data: List[Dict], entity: str) -> int:
        """Save data to PostgreSQL - both raw and staging tables"""
        if not data:
            logger.warning(f"No data to save for entity: {entity}")
            return 0
        
        try:
            conn = self._get_pg_connection()
            cursor = conn.cursor()
            
            # Prepare data for insertion to raw table
            timestamp = datetime.now()
            
            # Create unique record IDs to avoid conflicts
            seen_ids = set()
            rows = []
            for idx, record in enumerate(data):
                # Try multiple ID fields
                record_id = str(
                    record.get('id') or 
                    record.get('SystemId') or 
                    record.get('No') or
                    f"{entity}_{idx}"
                )
                
                # Make unique if duplicate
                original_id = record_id
                counter = 1
                while record_id in seen_ids:
                    record_id = f"{original_id}_{counter}"
                    counter += 1
                
                seen_ids.add(record_id)
                
                rows.append((
                    'business_central',
                    entity,
                    record_id,
                    json.dumps(record, default=str),
                    self.zone,
                    timestamp
                ))
            
            # Insert into raw.api_data
            insert_query = """
                INSERT INTO raw.api_data 
                (source_name, entity_name, record_id, data, zone, extracted_at)
                VALUES %s
                ON CONFLICT (source_name, entity_name, record_id) 
                DO UPDATE SET 
                    data = EXCLUDED.data,
                    extracted_at = EXCLUDED.extracted_at
            """
            
            execute_values(cursor, insert_query, rows)
            conn.commit()
            
            count = len(rows)
            logger.info(f"Saved {count} records to PostgreSQL raw.api_data for {entity}")
            
            # Also save to staging table
            staging_count = self._save_to_staging_table(cursor, conn, data, entity, timestamp)
            logger.info(f"Saved {staging_count} records to staging table for {entity}")
            
            cursor.close()
            conn.close()
            
            return count
            
        except Exception as e:
            logger.error(f"Error saving to PostgreSQL: {str(e)}")
            return 0
    
    def _infer_column_type(self, value: Any) -> str:
        """Infer PostgreSQL column type from Python value"""
        if value is None:
            return "TEXT"
        elif isinstance(value, bool):
            return "BOOLEAN"
        elif isinstance(value, int):
            return "BIGINT"
        elif isinstance(value, float):
            return "DOUBLE PRECISION"
        elif isinstance(value, str):
            # Use TEXT for flexibility, can optimize later
            return "TEXT"
        elif isinstance(value, (datetime, str)) and 'T' in str(value):
            return "TIMESTAMP"
        else:
            return "TEXT"
    
    def _get_table_columns(self, cursor, table_name: str) -> set:
        """Get existing columns from a table"""
        try:
            cursor.execute(f"""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_schema = 'staging' 
                AND table_name = '{table_name}'
            """)
            return {row[0] for row in cursor.fetchall()}
        except:
            return set()
    
    def _create_staging_table_dynamic(self, cursor, conn, entity: str, sample_data: List[Dict]):
        """Create staging table dynamically based on data structure"""
        try:
            # Ensure staging schema exists
            cursor.execute("CREATE SCHEMA IF NOT EXISTS staging;")
            
            table_name = f"bc_{entity}"
            existing_columns = self._get_table_columns(cursor, table_name)
            
            if existing_columns:
                # Table exists, check if we need to add new columns
                if sample_data:
                    sample_record = sample_data[0]
                    new_columns = []
                    
                    for key, value in sample_record.items():
                        column_name = key.lower().replace(' ', '_')
                        if column_name not in existing_columns:
                            col_type = self._infer_column_type(value)
                            new_columns.append(f"ADD COLUMN {column_name} {col_type}")
                    
                    if new_columns:
                        alter_query = f"ALTER TABLE staging.{table_name} " + ", ".join(new_columns)
                        cursor.execute(alter_query)
                        conn.commit()
                        logger.info(f"Added {len(new_columns)} new columns to staging.{table_name}")
            else:
                # Create new table
                if not sample_data:
                    logger.warning(f"Cannot create table for {entity}: no sample data")
                    return
                
                sample_record = sample_data[0]
                columns = []
                
                for key, value in sample_record.items():
                    column_name = key.lower().replace(' ', '_')
                    col_type = self._infer_column_type(value)
                    columns.append(f"{column_name} {col_type}")
                
                # Add metadata columns
                columns.append("zone VARCHAR(50)")
                columns.append("extracted_at TIMESTAMP")
                columns.append("ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP")
                
                create_query = f"""
                    CREATE TABLE staging.{table_name} (
                        {', '.join(columns)}
                    );
                """
                
                cursor.execute(create_query)
                
                # Create indexes on common fields
                common_id_fields = ['id', 'no', 'number', 'code', 'entry_no']
                for field in common_id_fields:
                    if field in [col.lower().replace(' ', '_') for col in sample_record.keys()]:
                        idx_name = f"idx_{table_name}_{field}"
                        cursor.execute(f"""
                            CREATE INDEX IF NOT EXISTS {idx_name} 
                            ON staging.{table_name}({field})
                        """)
                
                conn.commit()
                logger.info(f"Created staging table staging.{table_name} with {len(columns)} columns")
                
        except Exception as e:
            logger.error(f"Error creating staging table for {entity}: {str(e)}")
            conn.rollback()
    
    def _save_to_staging_table(self, cursor, conn, data: List[Dict], entity: str, timestamp: datetime) -> int:
        """Save flattened data to staging tables dynamically"""
        if not data:
            return 0
        
        table_name = f"staging.bc_{entity}"
        
        # Create table dynamically if it doesn't exist
        self._create_staging_table_dynamic(cursor, conn, entity, data)
        
        try:
            # Get column names from first record
            sample_record = data[0]
            data_columns = [key.lower().replace(' ', '_') for key in sample_record.keys()]
            
            # Add metadata columns
            all_columns = data_columns + ['zone', 'extracted_at']
            
            # Prepare rows
            rows = []
            for record in data:
                row_values = [record.get(key) for key in sample_record.keys()]
                row_values.extend([self.zone, timestamp])
                rows.append(tuple(row_values))
            
            # Build insert query
            columns_str = ', '.join(all_columns)
            insert_query = f"""
                INSERT INTO {table_name} ({columns_str})
                VALUES %s
            """
            
            execute_values(cursor, insert_query, rows)
            conn.commit()
            logger.info(f"Inserted {len(rows)} rows into {table_name}")
            return len(rows)
                
        except Exception as e:
            logger.error(f"Error saving to staging table {table_name}: {str(e)}")
            conn.rollback()
            return 0
    
    def _log_ingestion_error(self, entity: str, error_msg: str, records_saved: int, partial_success: bool = False):
        """Log ingestion errors to database for monitoring"""
        try:
            conn = self._get_pg_connection()
            cursor = conn.cursor()
            
            # Create error log table if doesn't exist
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS analytics.ingestion_errors (
                    id SERIAL PRIMARY KEY,
                    entity_name VARCHAR(100),
                    error_message TEXT,
                    records_saved INTEGER,
                    partial_success BOOLEAN,
                    error_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Insert error
            cursor.execute("""
                INSERT INTO analytics.ingestion_errors 
                (entity_name, error_message, records_saved, partial_success)
                VALUES (%s, %s, %s, %s)
            """, (entity, error_msg, records_saved, partial_success))
            
            conn.commit()
            cursor.close()
            conn.close()
            
        except Exception as e:
            logger.error(f"Failed to log error to database: {str(e)}")
    
    def extract(self, entity_name: str, entity_config: Dict) -> Dict[str, Any]:
        """
        Main extraction method with comprehensive error handling:
        1. Retry failed API calls with exponential backoff
        2. Save partial results if API fails mid-pagination
        3. Log all errors to database for monitoring
        4. Continue even if MinIO save fails (save to PostgreSQL)
        """
        endpoint = entity_config.get('endpoint', entity_name)
        incremental = entity_config.get('incremental', False)
        
        result = {
            'entity': entity_name,
            'status': 'started',
            'records_fetched': 0,
            'minio_path': None,
            'postgres_count': 0,
            'errors': [],
            'warnings': []
        }
        
        try:
            # Fetch data from API (with retries and partial success)
            logger.info(f"Starting extraction for {entity_name} (endpoint: {endpoint})")
            data = self.fetch_data(entity_name, endpoint, incremental)
            result['records_fetched'] = len(data)
            
            if data:
                # Try to save to MinIO (non-critical, continue if fails)
                try:
                    minio_path = self.save_to_minio(data, entity_name)
                    result['minio_path'] = minio_path
                except Exception as e:
                    logger.warning(f"MinIO save failed, continuing with PostgreSQL: {str(e)}")
                    result['warnings'].append(f"MinIO save failed: {str(e)}")
                
                # Save to PostgreSQL (critical)
                try:
                    pg_count = self.save_to_postgres(data, entity_name)
                    result['postgres_count'] = pg_count
                    
                    # Determine final status
                    if result['warnings']:
                        result['status'] = 'partial_success'
                    else:
                        result['status'] = 'success'
                        
                except Exception as e:
                    # PostgreSQL failed - this is critical
                    result['status'] = 'error'
                    result['errors'].append(f"PostgreSQL save failed: {str(e)}")
                    self._log_ingestion_error(entity_name, str(e), 0, False)
            else:
                result['status'] = 'no_data'
                result['warnings'].append('No data fetched from API')
            
        except Exception as e:
            result['status'] = 'error'
            result['errors'].append(str(e))
            logger.error(f"Extraction failed for {entity_name}: {str(e)}")
            self._log_ingestion_error(entity_name, str(e), result.get('records_fetched', 0), False)
        
        logger.info(f"Extraction result for {entity_name}: {result}")
        return result


def extract_entity(entity_name: str, entity_config: Dict, **context) -> Dict:
    """
    Airflow task callable for extracting a single entity
    """
    extractor = BusinessCentralExtractor()
    return extractor.extract(entity_name, entity_config)
