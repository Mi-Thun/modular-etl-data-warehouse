"""
PostgreSQL Client Utility
Provides a wrapper around PostgreSQL operations for the data engineering platform.
"""

import os
import json
import logging
from datetime import datetime
from typing import Optional, Dict, Any, List, Tuple
from contextlib import contextmanager

import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor, execute_batch

logger = logging.getLogger(__name__)


class PostgresClient:
    """PostgreSQL client wrapper for data warehouse operations."""
    
    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        database: Optional[str] = None,
        user: Optional[str] = None,
        password: Optional[str] = None
    ):
        """
        Initialize PostgreSQL client.
        
        Args:
            host: Database host (default from env)
            port: Database port (default from env)
            database: Database name (default from env)
            user: Database user (default from env)
            password: Database password (default from env)
        """
        self.host = host or os.getenv('POSTGRES_HOST', 'postgres')
        self.port = port or int(os.getenv('POSTGRES_PORT', '5432'))
        self.database = database or os.getenv('POSTGRES_DB', 'dwh')
        self.user = user or os.getenv('POSTGRES_USER', 'dwh')
        self.password = password or os.getenv('POSTGRES_PASSWORD', 'dwh123')
        
        self._connection = None
    
    @property
    def connection_string(self) -> str:
        """Get connection string for external tools."""
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"
    
    @property
    def jdbc_url(self) -> str:
        """Get JDBC URL for Spark."""
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"
    
    @contextmanager
    def connection(self):
        """
        Context manager for database connection.
        
        Yields:
            Database connection
        """
        conn = None
        try:
            conn = psycopg2.connect(
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.user,
                password=self.password
            )
            yield conn
        finally:
            if conn:
                conn.close()
    
    @contextmanager
    def cursor(self, dict_cursor: bool = False):
        """
        Context manager for database cursor.
        
        Args:
            dict_cursor: Use RealDictCursor for dict results
            
        Yields:
            Database cursor
        """
        with self.connection() as conn:
            cursor_factory = RealDictCursor if dict_cursor else None
            cur = conn.cursor(cursor_factory=cursor_factory)
            try:
                yield cur
                conn.commit()
            except Exception as e:
                conn.rollback()
                raise e
            finally:
                cur.close()
    
    def execute(self, query: str, params: Optional[Tuple] = None) -> bool:
        """
        Execute a single query.
        
        Args:
            query: SQL query
            params: Query parameters
            
        Returns:
            True if successful
        """
        try:
            with self.cursor() as cur:
                cur.execute(query, params)
            return True
        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            return False
    
    def fetch_all(
        self,
        query: str,
        params: Optional[Tuple] = None,
        as_dict: bool = True
    ) -> List[Dict[str, Any]]:
        """
        Execute query and fetch all results.
        
        Args:
            query: SQL query
            params: Query parameters
            as_dict: Return results as dictionaries
            
        Returns:
            List of results
        """
        try:
            with self.cursor(dict_cursor=as_dict) as cur:
                cur.execute(query, params)
                results = cur.fetchall()
                if as_dict:
                    return [dict(row) for row in results]
                return results
        except Exception as e:
            logger.error(f"Query fetch failed: {e}")
            return []
    
    def fetch_one(
        self,
        query: str,
        params: Optional[Tuple] = None,
        as_dict: bool = True
    ) -> Optional[Dict[str, Any]]:
        """
        Execute query and fetch one result.
        
        Args:
            query: SQL query
            params: Query parameters
            as_dict: Return result as dictionary
            
        Returns:
            Single result or None
        """
        try:
            with self.cursor(dict_cursor=as_dict) as cur:
                cur.execute(query, params)
                result = cur.fetchone()
                if result and as_dict:
                    return dict(result)
                return result
        except Exception as e:
            logger.error(f"Query fetch failed: {e}")
            return None
    
    def insert_batch(
        self,
        table: str,
        columns: List[str],
        data: List[Tuple],
        schema: str = "raw",
        batch_size: int = 1000
    ) -> int:
        """
        Insert batch of records.
        
        Args:
            table: Table name
            columns: Column names
            data: List of tuples with values
            schema: Schema name
            batch_size: Batch size for execute_batch
            
        Returns:
            Number of records inserted
        """
        if not data:
            return 0
            
        try:
            placeholders = ', '.join(['%s'] * len(columns))
            columns_str = ', '.join(columns)
            
            query = f"""
                INSERT INTO {schema}.{table} ({columns_str})
                VALUES ({placeholders})
            """
            
            with self.cursor() as cur:
                execute_batch(cur, query, data, page_size=batch_size)
            
            logger.info(f"Inserted {len(data)} records into {schema}.{table}")
            return len(data)
        except Exception as e:
            logger.error(f"Batch insert failed: {e}")
            return 0
    
    def upsert_batch(
        self,
        table: str,
        columns: List[str],
        data: List[Tuple],
        key_columns: List[str],
        schema: str = "raw",
        batch_size: int = 1000
    ) -> int:
        """
        Upsert (insert or update) batch of records.
        
        Args:
            table: Table name
            columns: Column names
            data: List of tuples with values
            key_columns: Columns for conflict detection
            schema: Schema name
            batch_size: Batch size for execute_batch
            
        Returns:
            Number of records processed
        """
        if not data:
            return 0
            
        try:
            placeholders = ', '.join(['%s'] * len(columns))
            columns_str = ', '.join(columns)
            key_str = ', '.join(key_columns)
            
            # Generate UPDATE SET clause for non-key columns
            update_cols = [c for c in columns if c not in key_columns]
            update_str = ', '.join([f"{c} = EXCLUDED.{c}" for c in update_cols])
            
            query = f"""
                INSERT INTO {schema}.{table} ({columns_str})
                VALUES ({placeholders})
                ON CONFLICT ({key_str})
                DO UPDATE SET {update_str}
            """
            
            with self.cursor() as cur:
                execute_batch(cur, query, data, page_size=batch_size)
            
            logger.info(f"Upserted {len(data)} records into {schema}.{table}")
            return len(data)
        except Exception as e:
            logger.error(f"Batch upsert failed: {e}")
            return 0
    
    def create_table_from_json(
        self,
        table: str,
        data: List[Dict[str, Any]],
        schema: str = "raw",
        drop_existing: bool = False
    ) -> bool:
        """
        Create table dynamically from JSON data.
        
        Args:
            table: Table name
            data: Sample data to infer schema
            schema: Schema name
            drop_existing: Drop existing table if exists
            
        Returns:
            True if successful
        """
        if not data:
            logger.warning("No data provided for table creation")
            return False
            
        try:
            # Infer column types from first record
            sample = data[0]
            columns = []
            
            for key, value in sample.items():
                col_name = key.lower().replace(' ', '_')
                if isinstance(value, bool):
                    col_type = "BOOLEAN"
                elif isinstance(value, int):
                    col_type = "BIGINT"
                elif isinstance(value, float):
                    col_type = "DOUBLE PRECISION"
                elif isinstance(value, dict) or isinstance(value, list):
                    col_type = "JSONB"
                else:
                    col_type = "TEXT"
                columns.append(f'"{col_name}" {col_type}')
            
            # Add metadata columns
            columns.extend([
                "_loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
                "_source TEXT"
            ])
            
            columns_def = ',\n  '.join(columns)
            
            with self.cursor() as cur:
                if drop_existing:
                    cur.execute(f'DROP TABLE IF EXISTS {schema}."{table}"')
                
                create_sql = f"""
                    CREATE TABLE IF NOT EXISTS {schema}."{table}" (
                      {columns_def}
                    )
                """
                cur.execute(create_sql)
            
            logger.info(f"Created table {schema}.{table}")
            return True
        except Exception as e:
            logger.error(f"Table creation failed: {e}")
            return False
    
    def table_exists(self, table: str, schema: str = "raw") -> bool:
        """
        Check if a table exists.
        
        Args:
            table: Table name
            schema: Schema name
            
        Returns:
            True if table exists
        """
        query = """
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_schema = %s AND table_name = %s
            )
        """
        result = self.fetch_one(query, (schema, table), as_dict=False)
        return result[0] if result else False
    
    def get_max_value(
        self,
        table: str,
        column: str,
        schema: str = "raw"
    ) -> Optional[Any]:
        """
        Get maximum value of a column (useful for incremental loads).
        
        Args:
            table: Table name
            column: Column name
            schema: Schema name
            
        Returns:
            Maximum value or None
        """
        if not self.table_exists(table, schema):
            return None
            
        query = f'SELECT MAX("{column}") as max_val FROM {schema}."{table}"'
        result = self.fetch_one(query)
        return result.get('max_val') if result else None
    
    def truncate_table(self, table: str, schema: str = "raw") -> bool:
        """
        Truncate a table.
        
        Args:
            table: Table name
            schema: Schema name
            
        Returns:
            True if successful
        """
        try:
            self.execute(f'TRUNCATE TABLE {schema}."{table}"')
            logger.info(f"Truncated table {schema}.{table}")
            return True
        except Exception as e:
            logger.error(f"Truncate failed: {e}")
            return False
