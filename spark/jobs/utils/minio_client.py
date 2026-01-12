"""
MinIO Client Utility
Provides a wrapper around MinIO operations for the data engineering platform.
"""

import os
import json
import logging
from datetime import datetime
from typing import Optional, Dict, Any, List
from io import BytesIO

from minio import Minio
from minio.error import S3Error

logger = logging.getLogger(__name__)


class MinIOClient:
    """MinIO client wrapper for data lake operations."""
    
    def __init__(
        self,
        endpoint: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        secure: bool = False
    ):
        """
        Initialize MinIO client.
        
        Args:
            endpoint: MinIO endpoint (default from env)
            access_key: MinIO access key (default from env)
            secret_key: MinIO secret key (default from env)
            secure: Use HTTPS (default False for local)
        """
        self.endpoint = endpoint or os.getenv('MINIO_ENDPOINT', 'minio:9000')
        self.access_key = access_key or os.getenv('MINIO_ROOT_USER', 'admin')
        self.secret_key = secret_key or os.getenv('MINIO_ROOT_PASSWORD', 'admin123456')
        
        self.client = Minio(
            self.endpoint,
            access_key=self.access_key,
            secret_key=self.secret_key,
            secure=secure
        )
        
    def ensure_bucket(self, bucket_name: str) -> bool:
        """
        Ensure a bucket exists, create if not.
        
        Args:
            bucket_name: Name of the bucket
            
        Returns:
            True if bucket exists or was created
        """
        try:
            if not self.client.bucket_exists(bucket_name):
                self.client.make_bucket(bucket_name)
                logger.info(f"Created bucket: {bucket_name}")
            return True
        except S3Error as e:
            logger.error(f"Failed to ensure bucket {bucket_name}: {e}")
            return False
    
    def upload_json(
        self,
        bucket: str,
        object_path: str,
        data: Any,
        metadata: Optional[Dict[str, str]] = None
    ) -> bool:
        """
        Upload JSON data to MinIO.
        
        Args:
            bucket: Bucket name
            object_path: Object path in bucket
            data: Data to serialize as JSON
            metadata: Optional metadata dictionary
            
        Returns:
            True if successful
        """
        try:
            self.ensure_bucket(bucket)
            
            json_bytes = json.dumps(data, default=str).encode('utf-8')
            data_stream = BytesIO(json_bytes)
            
            self.client.put_object(
                bucket,
                object_path,
                data_stream,
                length=len(json_bytes),
                content_type='application/json',
                metadata=metadata
            )
            logger.info(f"Uploaded {len(json_bytes)} bytes to {bucket}/{object_path}")
            return True
        except S3Error as e:
            logger.error(f"Failed to upload to {bucket}/{object_path}: {e}")
            return False
    
    def upload_parquet(
        self,
        bucket: str,
        object_path: str,
        data_bytes: bytes,
        metadata: Optional[Dict[str, str]] = None
    ) -> bool:
        """
        Upload Parquet data to MinIO.
        
        Args:
            bucket: Bucket name
            object_path: Object path in bucket
            data_bytes: Parquet file bytes
            metadata: Optional metadata dictionary
            
        Returns:
            True if successful
        """
        try:
            self.ensure_bucket(bucket)
            
            data_stream = BytesIO(data_bytes)
            
            self.client.put_object(
                bucket,
                object_path,
                data_stream,
                length=len(data_bytes),
                content_type='application/octet-stream',
                metadata=metadata
            )
            logger.info(f"Uploaded parquet {len(data_bytes)} bytes to {bucket}/{object_path}")
            return True
        except S3Error as e:
            logger.error(f"Failed to upload parquet to {bucket}/{object_path}: {e}")
            return False
    
    def download_json(self, bucket: str, object_path: str) -> Optional[Any]:
        """
        Download and parse JSON from MinIO.
        
        Args:
            bucket: Bucket name
            object_path: Object path in bucket
            
        Returns:
            Parsed JSON data or None
        """
        try:
            response = self.client.get_object(bucket, object_path)
            data = json.loads(response.read().decode('utf-8'))
            response.close()
            response.release_conn()
            return data
        except S3Error as e:
            logger.error(f"Failed to download {bucket}/{object_path}: {e}")
            return None
    
    def list_objects(
        self,
        bucket: str,
        prefix: str = "",
        recursive: bool = True
    ) -> List[str]:
        """
        List objects in a bucket.
        
        Args:
            bucket: Bucket name
            prefix: Object prefix filter
            recursive: Include subdirectories
            
        Returns:
            List of object names
        """
        try:
            objects = self.client.list_objects(bucket, prefix=prefix, recursive=recursive)
            return [obj.object_name for obj in objects]
        except S3Error as e:
            logger.error(f"Failed to list objects in {bucket}/{prefix}: {e}")
            return []
    
    def delete_object(self, bucket: str, object_path: str) -> bool:
        """
        Delete an object from MinIO.
        
        Args:
            bucket: Bucket name
            object_path: Object path in bucket
            
        Returns:
            True if successful
        """
        try:
            self.client.remove_object(bucket, object_path)
            logger.info(f"Deleted {bucket}/{object_path}")
            return True
        except S3Error as e:
            logger.error(f"Failed to delete {bucket}/{object_path}: {e}")
            return False
    
    def get_object_info(self, bucket: str, object_path: str) -> Optional[Dict[str, Any]]:
        """
        Get object metadata.
        
        Args:
            bucket: Bucket name
            object_path: Object path in bucket
            
        Returns:
            Object info dictionary or None
        """
        try:
            stat = self.client.stat_object(bucket, object_path)
            return {
                'bucket': bucket,
                'object': object_path,
                'size': stat.size,
                'etag': stat.etag,
                'content_type': stat.content_type,
                'last_modified': stat.last_modified.isoformat() if stat.last_modified else None,
                'metadata': dict(stat.metadata) if stat.metadata else {}
            }
        except S3Error as e:
            logger.error(f"Failed to get info for {bucket}/{object_path}: {e}")
            return None
    
    def generate_path(
        self,
        source: str,
        entity: str,
        layer: str = "raw",
        extension: str = "json"
    ) -> str:
        """
        Generate a standardized object path.
        
        Args:
            source: Data source name (e.g., 'business_central')
            entity: Entity name (e.g., 'item_cards')
            layer: Data layer (raw, staging, marts)
            extension: File extension
            
        Returns:
            Formatted object path
        """
        timestamp = datetime.now()
        date_partition = timestamp.strftime('%Y/%m/%d')
        filename = f"{entity}_{timestamp.strftime('%Y%m%d_%H%M%S')}.{extension}"
        
        return f"{source}/{date_partition}/{filename}"
