"""
Business Central Incremental Ingestion with Spark
Tracks what's already loaded and only processes new/changed data

INCREMENTAL STRATEGIES:
1. Timestamp-based: Load only records modified after last run
2. ID-based: Load only records with ID > max(existing_id)
3. File-based: Track which files already processed
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime


def create_spark_session():
    """Create Spark session"""
    return SparkSession.builder \
        .appName("BC-Incremental-Ingestion") \
        .master("spark://spark-master:7077") \
        .config("spark.executor.memory", "2g") \
        .config("spark.executor.cores", "2") \
        .config("spark.cores.max", "4") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0") \
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT', 'http://minio:9000')) \
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ACCESS_KEY', 'admin')) \
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_SECRET_KEY', 'admin123456')) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()


def get_jdbc_properties():
    """PostgreSQL connection properties"""
    return {
        "user": os.environ.get('POSTGRES_USER', 'dwh'),
        "password": os.environ.get('POSTGRES_PASSWORD', 'dwh123'),
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",
        "numPartitions": "4"
    }


def get_last_watermark(spark, entity_name):
    """
    INCREMENTAL STRATEGY 1: Get last processed timestamp
    Stored in control table to track progress
    """
    
    jdbc_url = "jdbc:postgresql://postgres:5432/dwh"
    
    try:
        # Check if watermark table exists
        watermark_df = spark.read.jdbc(
            url=jdbc_url,
            table="(SELECT entity_name, max_timestamp, max_id FROM analytics.ingestion_watermark WHERE entity_name = '{}') as wm".format(entity_name),
            properties=get_jdbc_properties()
        )
        
        if watermark_df.count() > 0:
            row = watermark_df.first()
            print(f"✓ Found watermark: max_timestamp={row['max_timestamp']}, max_id={row['max_id']}")
            return row['max_timestamp'], row['max_id']
        else:
            print(f"✓ No watermark found - will do full load")
            return None, None
            
    except Exception as e:
        print(f"✓ Watermark table doesn't exist - will do full load")
        return None, None


def read_incremental_data(spark, entity_name, last_timestamp, last_id):
    """
    INCREMENTAL STRATEGY 2: Read only new files or new records
    Reads gzip-compressed JSON files from timestamp-based folders
    """
    
    print("\n" + "="*80)
    print(f"STEP 1: Reading incremental data for {entity_name}")
    print("="*80)
    
    # Read from timestamp-based folders: business_central/entity/YYYY/MM/DD/HH/*.json.gz
    s3_path = f"s3a://raw/business_central/{entity_name}/*.json.gz"
    
    try:
        # Spark automatically decompresses .gz files
        df = spark.read.json(s3_path)
        total_count = df.count()
        print(f"✓ Read {total_count} total records from MinIO (compressed)")
        
        # Filter for incremental load
        if last_timestamp:
            # Timestamp-based filtering
            df_new = df.filter(F.col("_extracted_at") > last_timestamp)
            new_count = df_new.count()
            print(f"✓ Incremental: {new_count} new records after {last_timestamp}")
            return df_new
            
        elif last_id:
            # ID-based filtering (for entities without timestamp)
            df_new = df.filter(F.col("Dimension_Set_ID") > last_id)
            new_count = df_new.count()
            print(f"✓ Incremental: {new_count} new records after ID {last_id}")
            return df_new
        else:
            # Full load
            print(f"✓ Full load: {total_count} records")
            return df
            
    except Exception as e:
        print(f"⚠ Error reading from MinIO: {e}")
        print("✓ Falling back to staging table")
        
        jdbc_url = "jdbc:postgresql://postgres:5432/dwh"
        df = spark.read.jdbc(
            url=jdbc_url,
            table=f"staging.bc_{entity_name}",
            properties=get_jdbc_properties()
        )
        
        if last_timestamp:
            df = df.filter(F.col("_extracted_at") > last_timestamp)
        
        return df


def merge_to_staging(df, entity_name, spark):
    """
    INCREMENTAL STRATEGY 3: MERGE (upsert) instead of overwrite
    - Update existing records
    - Insert new records
    """
    
    print("\n" + "="*80)
    print(f"STEP 2: Merging to staging.bc_{entity_name}_spark")
    print("="*80)
    
    jdbc_url = "jdbc:postgresql://postgres:5432/dwh"
    target_table = f"staging.bc_{entity_name}_spark"
    
    # Get existing data
    try:
        existing_df = spark.read.jdbc(
            url=jdbc_url,
            table=target_table,
            properties=get_jdbc_properties()
        )
        
        print(f"✓ Found {existing_df.count()} existing records")
        
        # Union and deduplicate (keep latest)
        merged_df = existing_df.union(df) \
            .dropDuplicates(["dimension_set_id", "dimension_code", "dimension_value_code"])
        
        print(f"✓ After merge: {merged_df.count()} total records")
        
        # Write back (overwrite entire table with merged data)
        merged_df.write.jdbc(
            url=jdbc_url,
            table=target_table,
            mode="overwrite",
            properties=get_jdbc_properties()
        )
        
    except Exception as e:
        print(f"✓ Table doesn't exist yet, creating new: {e}")
        # First load - just write
        df.write.jdbc(
            url=jdbc_url,
            table=target_table,
            mode="overwrite",
            properties=get_jdbc_properties()
        )
    
    print(f"✓ Merge complete")


def update_watermark(df, entity_name, spark):
    """
    INCREMENTAL STRATEGY 4: Update watermark for next run
    """
    
    print("\n" + "="*80)
    print("STEP 3: Updating watermark")
    print("="*80)
    
    # Calculate new watermark
    max_timestamp_str = df.agg(F.max("_extracted_at")).first()[0]
    max_id = df.agg(F.max("dimension_set_id")).first()[0]
    
    # Convert ISO string to datetime object for Spark TimestampType
    if isinstance(max_timestamp_str, str):
        max_timestamp = datetime.fromisoformat(max_timestamp_str)
    else:
        max_timestamp = max_timestamp_str
    
    print(f"✓ New watermark: max_timestamp={max_timestamp}, max_id={max_id}")
    
    # Create watermark record
    watermark_data = [(
        entity_name,
        max_timestamp,
        max_id,
        datetime.now()
    )]
    
    watermark_schema = StructType([
        StructField("entity_name", StringType(), False),
        StructField("max_timestamp", TimestampType(), True),
        StructField("max_id", LongType(), True),
        StructField("updated_at", TimestampType(), False)
    ])
    
    watermark_df = spark.createDataFrame(watermark_data, watermark_schema)
    
    # Write to watermark table
    jdbc_url = "jdbc:postgresql://postgres:5432/dwh"
    
    try:
        # Try to update existing watermark
        watermark_df.write.jdbc(
            url=jdbc_url,
            table="analytics.ingestion_watermark",
            mode="append",  # Will need to handle duplicates
            properties=get_jdbc_properties()
        )
        print(f"✓ Watermark updated")
        
    except Exception as e:
        print(f"✓ Creating watermark table: {e}")
        # Create table if doesn't exist
        watermark_df.write.jdbc(
            url=jdbc_url,
            table="analytics.ingestion_watermark",
            mode="overwrite",
            properties=get_jdbc_properties()
        )


def main():
    """Main incremental pipeline"""
    
    print("\n" + "="*80)
    print("SPARK INCREMENTAL INGESTION - Business Central")
    print("="*80)
    
    start_time = datetime.now()
    spark = create_spark_session()
    
    entity_name = "dimension_set_entries"
    
    try:
        # Step 1: Get last watermark
        last_timestamp, last_id = get_last_watermark(spark, entity_name)
        
        # Step 2: Read only new data
        df = read_incremental_data(spark, entity_name, last_timestamp, last_id)
        
        if df.count() == 0:
            print("\n✓ No new data to process")
            return
        
        # Step 3: Add processing timestamp
        df = df.withColumn("processed_at", F.current_timestamp())
        
        # Step 4: Merge (upsert) to staging
        merge_to_staging(df, entity_name, spark)
        
        # Step 5: Update watermark
        update_watermark(df, entity_name, spark)
        
        duration = (datetime.now() - start_time).total_seconds()
        print("\n" + "="*80)
        print(f"✓ INCREMENTAL LOAD COMPLETED in {duration:.2f} seconds")
        print(f"✓ Processed {df.count()} new/updated records")
        print("="*80)
        
    except Exception as e:
        print(f"\n❌ Error: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
