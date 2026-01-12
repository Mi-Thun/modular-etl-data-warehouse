"""
Base API Connector for Spark Jobs
Provides common functionality for all API-based data sources
"""

import os
import json
import logging
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Dict, List, Optional, Generator, Any

import requests
from requests.auth import HTTPBasicAuth
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from requests.exceptions import Timeout, RequestException, ConnectionError, HTTPError

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StringType, StructField

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BaseAPIConnector(ABC):
    """Base class for all API connectors"""
    
    def __init__(self, spark: SparkSession, config: Dict[str, Any]):
        self.spark = spark
        self.config = config
        self.source_name = config.get('source_name', 'unknown')
        self.zone = config.get('zone', 'USA')
        
        # MinIO configuration
        self.minio_endpoint = os.environ.get('MINIO_ENDPOINT', 'http://minio:9000')
        self.minio_access_key = os.environ.get('MINIO_ACCESS_KEY', 'admin')
        self.minio_secret_key = os.environ.get('MINIO_SECRET_KEY', 'admin123456')
        
        # Configure Spark for S3/MinIO
        self._configure_spark_s3()
    
    def _configure_spark_s3(self):
        """Configure Spark session for S3/MinIO access"""
        hadoop_conf = self.spark._jsc.hadoopConfiguration()
        hadoop_conf.set("fs.s3a.endpoint", self.minio_endpoint)
        hadoop_conf.set("fs.s3a.access.key", self.minio_access_key)
        hadoop_conf.set("fs.s3a.secret.key", self.minio_secret_key)
        hadoop_conf.set("fs.s3a.path.style.access", "true")
        hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    
    @abstractmethod
    def get_access_token(self) -> Optional[str]:
        """Get authentication token (override in subclass)"""
        pass
    
    @abstractmethod
    def fetch_data(self, entity: str, **kwargs) -> Generator[List[Dict], None, None]:
        """Fetch data from API (override in subclass)"""
        pass
    
    def save_to_minio(self, data: List[Dict], entity: str, bucket: str = "raw"):
        """Save data to MinIO as JSON"""
        if not data:
            logger.warning(f"No data to save for entity: {entity}")
            return
        
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        path = f"s3a://{bucket}/{self.source_name}/{entity}/{timestamp}.json"
        
        # Convert to DataFrame and save
        df = self.spark.createDataFrame(data)
        df.write.mode("overwrite").json(path)
        
        logger.info(f"Saved {len(data)} records to {path}")
        return path
    
    def save_to_postgres(self, df: DataFrame, table: str, schema: str = "raw", mode: str = "append"):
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


class BusinessCentralConnector(BaseAPIConnector):
    """Connector for Microsoft Business Central API"""
    
    def __init__(self, spark: SparkSession, config: Dict[str, Any]):
        super().__init__(spark, config)
        self.source_name = "business_central"
        
        # API Configuration
        self.token_url = os.environ.get('BC_TOKEN_URL', config.get('token_url', ''))
        self.client_id = os.environ.get('BC_CLIENT_ID', config.get('client_id', ''))
        self.client_secret = os.environ.get('BC_CLIENT_SECRET', config.get('client_secret', ''))
        self.base_url = os.environ.get('BC_BASE_URL', config.get('base_url', ''))
        
        # Request configuration
        self.timeout_connect = config.get('timeout_connect', 180)
        self.timeout_read = config.get('timeout_read', 300)
        
        self._access_token = None
    
    def get_access_token(self) -> Optional[str]:
        """Get OAuth2 access token from Microsoft"""
        if self._access_token:
            return self._access_token
        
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
                timeout=(self.timeout_connect, self.timeout_read)
            )
            
            if response.status_code != 200:
                logger.error(f"Failed to get token: {response.text}")
                return None
            
            self._access_token = response.json().get('access_token')
            logger.info("Successfully obtained Business Central access token")
            return self._access_token
            
        except Exception as e:
            logger.error(f"Error getting access token: {str(e)}")
            return None
    
    @retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type((Timeout, ConnectionError, HTTPError, RequestException)),
    )
    def _request(self, url: str) -> Optional[Dict]:
        """Make authenticated request to Business Central API"""
        access_token = self.get_access_token()
        if not access_token:
            return None
        
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json"
        }
        
        response = requests.get(
            url,
            headers=headers,
            timeout=(self.timeout_connect, self.timeout_read)
        )
        
        if response.status_code == 401:
            # Token expired, get new one
            self._access_token = None
            access_token = self.get_access_token()
            headers["Authorization"] = f"Bearer {access_token}"
            response = requests.get(url, headers=headers, timeout=(self.timeout_connect, self.timeout_read))
        
        if response.status_code != 200:
            logger.error(f"Request failed: {response.status_code} - {response.text}")
            return None
        
        return response.json()
    
    def fetch_data(self, entity: str, last_value: Optional[str] = None, **kwargs) -> Generator[List[Dict], None, None]:
        """Fetch paginated data from Business Central API"""
        endpoint = kwargs.get('endpoint', entity)
        key_field = kwargs.get('key_field', 'id')
        is_incremental = kwargs.get('incremental', False)
        incremental_field = kwargs.get('incremental_field', key_field)
        
        url = f"{self.base_url}/{endpoint}"
        
        # Add incremental filter if applicable
        if is_incremental and last_value:
            url = f"{url}?$filter={incremental_field} gt {last_value}"
        
        while url:
            result = self._request(url)
            
            if result is None:
                logger.warning(f"No data returned for {entity}")
                yield []
                break
            
            data = result.get('value', [])
            
            # Add metadata
            for item in data:
                item['_source'] = self.source_name
                item['_entity'] = entity
                item['_zone'] = self.zone
                item['_extracted_at'] = datetime.now().isoformat()
            
            yield data
            logger.info(f"Fetched {len(data)} records from {entity}")
            
            # Get next page
            url = result.get('@odata.nextLink')
            if url and url == result.get('@odata.nextLink'):
                break


class ShopifyConnector(BaseAPIConnector):
    """Connector for Shopify OData API"""
    
    def __init__(self, spark: SparkSession, config: Dict[str, Any]):
        super().__init__(spark, config)
        self.source_name = "shopify"
        
        # API Configuration
        self.base_url = os.environ.get('SHOPIFY_API_URL', config.get('base_url', ''))
        self.username = os.environ.get('SHOPIFY_USERNAME', config.get('username', ''))
        self.password = os.environ.get('SHOPIFY_PASSWORD', config.get('password', ''))
        
        # Request configuration
        self.timeout_connect = config.get('timeout_connect', 120)
        self.timeout_read = config.get('timeout_read', 120)
    
    def get_access_token(self) -> Optional[str]:
        """Shopify uses basic auth, no token needed"""
        return None
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type(Timeout),
    )
    def _request(self, url: str) -> Optional[Dict]:
        """Make authenticated request to Shopify API"""
        auth = HTTPBasicAuth(self.username, self.password)
        headers = {'Accept': 'application/json'}
        
        try:
            response = requests.get(
                url,
                auth=auth,
                headers=headers,
                timeout=(self.timeout_connect, self.timeout_read)
            )
            
            if response.status_code != 200:
                logger.error(f"Request failed: {response.status_code} - {response.text}")
                return None
            
            return response.json()
            
        except Timeout:
            logger.error(f"Request timed out: {url}")
            raise
        except RequestException as e:
            logger.error(f"Request error: {str(e)}")
            return None
    
    def fetch_data(self, entity: str, **kwargs) -> Generator[List[Dict], None, None]:
        """Fetch paginated data from Shopify API"""
        endpoint = kwargs.get('endpoint', entity)
        guid = kwargs.get('guid', '')
        
        # Build URL based on module
        if guid:
            url = f"{self.base_url}/{guid}/{endpoint}"
        else:
            url = f"{self.base_url}/{endpoint}"
        
        while url:
            result = self._request(url)
            
            if result is None:
                logger.warning(f"No data returned for {entity}")
                yield []
                break
            
            data = result.get('value', [])
            
            # Add metadata
            for item in data:
                item['_source'] = self.source_name
                item['_entity'] = entity
                item['_zone'] = self.zone
                item['_extracted_at'] = datetime.now().isoformat()
            
            yield data
            logger.info(f"Fetched {len(data)} records from {entity}")
            
            # Get next page
            next_link = result.get('@odata.nextLink')
            if next_link and next_link != url:
                url = next_link
            else:
                break


def get_connector(source_type: str, spark: SparkSession, config: Dict[str, Any]) -> BaseAPIConnector:
    """Factory function to get the appropriate connector"""
    connectors = {
        'business_central': BusinessCentralConnector,
        'shopify': ShopifyConnector,
    }
    
    connector_class = connectors.get(source_type)
    if not connector_class:
        raise ValueError(f"Unknown source type: {source_type}")
    
    return connector_class(spark, config)
