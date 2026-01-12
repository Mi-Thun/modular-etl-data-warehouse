# =============================================================================
# Spark Dockerfile
# =============================================================================
FROM apache/spark:3.5.0-python3

USER root

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    wget \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies (compatible with Python 3.8)
RUN pip install --no-cache-dir \
    boto3>=1.34.0 \
    minio>=7.2.0 \
    psycopg2-binary>=2.9.0 \
    pandas>=2.0.0 \
    pyarrow>=14.0.0 \
    requests>=2.31.0 \
    tenacity>=8.2.0 \
    paramiko>=3.4.0 \
    openpyxl>=3.1.0 \
    python-dotenv>=1.0.0

# Download required JARs for S3/MinIO connectivity
RUN wget -q -P /opt/spark/jars/ https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    wget -q -P /opt/spark/jars/ https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    wget -q -P /opt/spark/jars/ https://repo1.maven.org/maven2/org/postgresql/postgresql/42.6.0/postgresql-42.6.0.jar

# Create app directories
RUN mkdir -p /opt/spark/app /opt/spark/config /opt/spark/logs

# Set permissions
RUN chmod -R 777 /opt/spark

WORKDIR /opt/spark/app
