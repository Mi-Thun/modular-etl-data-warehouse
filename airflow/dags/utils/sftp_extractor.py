"""
SFTP Extractor
Lightweight extraction module for SFTP files
Saves data to MinIO and PostgreSQL without requiring Spark
"""

import os
import json
import logging
import csv
from datetime import datetime
from typing import Dict, List, Optional, Any
from io import StringIO

import paramiko
import boto3
from botocore.client import Config
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SFTPExtractor:
    """Lightweight extractor for SFTP files"""
    
    def __init__(self):
        # SFTP Configuration
        self.sftp_host = os.environ.get('SFTP_HOST', '')
        self.sftp_user = os.environ.get('SFTP_USER', '')
        self.sftp_password = os.environ.get('SFTP_PASSWORD', '')
        self.sftp_dir = os.environ.get('SFTP_DIR', '/upload')
        self.sftp_port = int(os.environ.get('SFTP_PORT', '22'))
        self.zone = os.environ.get('SFTP_ZONE', 'AUS')
        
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
    
    def _get_sftp_connection(self):
        """Establish SFTP connection"""
        if not self.sftp_host or not self.sftp_user:
            logger.warning("SFTP credentials not configured")
            return None, None
        
        try:
            transport = paramiko.Transport((self.sftp_host, self.sftp_port))
            transport.connect(username=self.sftp_user, password=self.sftp_password)
            sftp = paramiko.SFTPClient.from_transport(transport)
            logger.info(f"Connected to SFTP server: {self.sftp_host}")
            return sftp, transport
        except Exception as e:
            logger.error(f"Failed to connect to SFTP: {str(e)}")
            return None, None
    
    def fetch_csv_file(self, report_name: str, filename_pattern: str) -> List[Dict]:
        """Fetch and parse CSV file from SFTP"""
        sftp, transport = self._get_sftp_connection()
        if not sftp:
            return []
        
        all_data = []
        
        try:
            # List files in directory
            files = sftp.listdir(self.sftp_dir)
            
            # Find matching files
            matching_files = [f for f in files if filename_pattern in f and f.endswith('.csv')]
            
            if not matching_files:
                logger.warning(f"No files found matching pattern: {filename_pattern}")
                return []
            
            # Process most recent file
            matching_files.sort(reverse=True)
            target_file = matching_files[0]
            remote_path = f"{self.sftp_dir}/{target_file}"
            
            logger.info(f"Processing file: {target_file}")
            
            # Download and read file
            with sftp.file(remote_path, 'r') as remote_file:
                content = remote_file.read().decode('utf-8')
                
                # Parse CSV
                csv_reader = csv.DictReader(StringIO(content))
                for row in csv_reader:
                    row['_source'] = 'sftp'
                    row['_entity'] = report_name
                    row['_zone'] = self.zone
                    row['_extracted_at'] = datetime.now().isoformat()
                    row['_filename'] = target_file
                    all_data.append(row)
                
                logger.info(f"Parsed {len(all_data)} records from {target_file}")
        
        except Exception as e:
            logger.error(f"Error fetching SFTP file: {str(e)}")
        
        finally:
            if sftp:
                sftp.close()
            if transport:
                transport.close()
        
        return all_data
    
    def save_to_minio(self, data: List[Dict], report_name: str) -> Optional[str]:
        """Save data to MinIO as JSON"""
        if not data:
            logger.warning(f"No data to save for report: {report_name}")
            return None
        
        if not self.s3_client:
            logger.error("MinIO client not initialized")
            return None
        
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        key = f"sftp/{report_name}/{timestamp}.json"
        
        try:
            # Convert to JSON
            json_data = json.dumps(data, default=str)
            
            # Upload to MinIO
            self.s3_client.put_object(
                Bucket=self.minio_bucket,
                Key=key,
                Body=json_data.encode('utf-8'),
                ContentType='application/json'
            )
            
            path = f"s3://{self.minio_bucket}/{key}"
            logger.info(f"Saved {len(data)} records to {path}")
            return path
            
        except Exception as e:
            logger.error(f"Error saving to MinIO: {str(e)}")
            return None
    
    def save_to_postgres(self, data: List[Dict], report_name: str) -> int:
        """Save data to PostgreSQL"""
        if not data:
            logger.warning(f"No data to save for report: {report_name}")
            return 0
        
        try:
            conn = self._get_pg_connection()
            cursor = conn.cursor()
            
            # Prepare data for insertion
            timestamp = datetime.now()
            rows = []
            
            for idx, record in enumerate(data):
                # Use filename + row index as unique ID
                record_id = f"{record.get('_filename', 'unknown')}_{idx}"
                rows.append((
                    'sftp',
                    report_name,
                    record_id,
                    json.dumps(record, default=str),
                    self.zone,
                    timestamp
                ))
            
            # Insert using execute_values for efficiency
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
            logger.info(f"Saved {count} records to PostgreSQL raw.api_data for {report_name}")
            
            cursor.close()
            conn.close()
            
            return count
            
        except Exception as e:
            logger.error(f"Error saving to PostgreSQL: {str(e)}")
            return 0
    
    def extract(self, report_name: str, report_config: Dict) -> Dict[str, Any]:
        """
        Main extraction method - fetches SFTP file and saves to both MinIO and PostgreSQL
        """
        filename_pattern = report_config.get('file_pattern', report_name)
        
        result = {
            'report': report_name,
            'status': 'started',
            'records_fetched': 0,
            'minio_path': None,
            'postgres_count': 0,
            'errors': []
        }
        
        try:
            # Fetch data from SFTP
            logger.info(f"Starting extraction for {report_name} (pattern: {filename_pattern})")
            data = self.fetch_csv_file(report_name, filename_pattern)
            result['records_fetched'] = len(data)
            
            if data:
                # Save to MinIO
                minio_path = self.save_to_minio(data, report_name)
                result['minio_path'] = minio_path
                
                # Save to PostgreSQL
                pg_count = self.save_to_postgres(data, report_name)
                result['postgres_count'] = pg_count
                
                result['status'] = 'success'
            else:
                result['status'] = 'no_data'
                result['errors'].append('No data fetched from SFTP')
            
        except Exception as e:
            result['status'] = 'error'
            result['errors'].append(str(e))
            logger.error(f"Extraction failed for {report_name}: {str(e)}")
        
        logger.info(f"Extraction result for {report_name}: {result}")
        return result


def extract_report(report_name: str, report_config: Dict, **context) -> Dict:
    """
    Airflow task callable for extracting a single SFTP report
    """
    extractor = SFTPExtractor()
    return extractor.extract(report_name, report_config)
