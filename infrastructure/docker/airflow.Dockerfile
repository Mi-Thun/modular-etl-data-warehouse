# =============================================================================
# Airflow Dockerfile - Simplified
# =============================================================================
FROM apache/airflow:2.8.1-python3.11

USER root

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    wget \
    git \
    ca-certificates \
    gnupg \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Install Docker CLI (latest version from official Docker repository)
RUN install -m 0755 -d /etc/apt/keyrings && \
    curl -fsSL https://download.docker.com/linux/debian/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg && \
    chmod a+r /etc/apt/keyrings/docker.gpg && \
    echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/debian bookworm stable" | tee /etc/apt/sources.list.d/docker.list > /dev/null && \
    apt-get update && \
    apt-get install -y docker-ce-cli && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Add airflow user to docker group (GID 983 matches host docker group)
RUN groupadd -g 983 docker || true && usermod -aG docker airflow

USER airflow

# Copy requirements file
COPY requirements-airflow.txt /tmp/requirements-airflow.txt

# Install Python dependencies as airflow user
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt

# Set working directory
WORKDIR /opt/airflow
