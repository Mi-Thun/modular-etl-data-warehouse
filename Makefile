# =============================================================================
# DWH Data Engineering Platform - Makefile
# =============================================================================
# Usage:
#   make help          - Show this help message
#   make build         - Build all Docker images
#   make up            - Start all services
#   make down          - Stop all services
#   make restart       - Restart all services
#   make logs          - View logs from all services
# =============================================================================

.PHONY: help build up down restart logs clean status \
        airflow-logs spark-logs postgres-logs minio-logs \
        airflow-shell spark-shell postgres-shell \
        dbt-run dbt-test dbt-docs \
        init-env test-connections

# Default target
.DEFAULT_GOAL := help

# Project settings
PROJECT_NAME := dwh-data-engineering
COMPOSE_FILE := docker-compose.yml
ENV_FILE := .env

# Colors for terminal output
RED := \033[0;31m
GREEN := \033[0;32m
YELLOW := \033[0;33m
BLUE := \033[0;34m
NC := \033[0m # No Color

# =============================================================================
# Help
# =============================================================================
help:
	@echo "$(BLUE)=============================================================================$(NC)"
	@echo "$(BLUE)  DWH Data Engineering Platform - Makefile Commands$(NC)"
	@echo "$(BLUE)=============================================================================$(NC)"
	@echo ""
	@echo "$(GREEN)Setup Commands:$(NC)"
	@echo "  make init-env        - Create .env file from .env.example"
	@echo "  make build           - Build all Docker images"
	@echo "  make build-no-cache  - Build all Docker images without cache"
	@echo ""
	@echo "$(GREEN)Service Commands:$(NC)"
	@echo "  make up              - Start all services"
	@echo "  make down            - Stop all services"
	@echo "  make restart         - Restart all services"
	@echo "  make status          - Show status of all services"
	@echo "  make logs            - View logs from all services"
	@echo ""
	@echo "$(GREEN)Individual Service Logs:$(NC)"
	@echo "  make airflow-logs    - View Airflow logs"
	@echo "  make spark-logs      - View Spark logs"
	@echo "  make postgres-logs   - View PostgreSQL logs"
	@echo "  make minio-logs      - View MinIO logs"
	@echo ""
	@echo "$(GREEN)Shell Access:$(NC)"
	@echo "  make airflow-shell   - Open shell in Airflow container"
	@echo "  make spark-shell     - Open shell in Spark master container"
	@echo "  make postgres-shell  - Open psql shell in PostgreSQL"
	@echo ""
	@echo "$(GREEN)DBT Commands:$(NC)"
	@echo "  make dbt-run         - Run all DBT models"
	@echo "  make dbt-test        - Run DBT tests"
	@echo "  make dbt-docs        - Generate and serve DBT docs"
	@echo ""
	@echo "$(GREEN)Spark Commands:$(NC)"
	@echo "  make spark-submit    - Submit a Spark job (JOB=path/to/job.py)"
	@echo "  make run-bc          - Run Business Central ingestion"
	@echo "  make run-shopify     - Run Shopify ingestion"
	@echo "  make run-sftp        - Run SFTP ingestion"
	@echo ""
	@echo "$(GREEN)Cleanup Commands:$(NC)"
	@echo "  make clean           - Stop and remove all containers, networks"
	@echo "  make clean-all       - Clean + remove volumes (DATA LOSS!)"
	@echo ""
	@echo "$(GREEN)Testing:$(NC)"
	@echo "  make test-connections - Test all service connections"
	@echo ""
	@echo "$(BLUE)=============================================================================$(NC)"
	@echo "$(YELLOW)Service URLs:$(NC)"
	@echo "  Airflow:    http://localhost:8088  (admin/admin)"
	@echo "  Spark:      http://localhost:8080"
	@echo "  MinIO:      http://localhost:9001  (admin/admin123456)"
	@echo "  pgAdmin:    http://localhost:5050  (admin@dwh.local/admin123)"
	@echo "  PostgreSQL: localhost:5432         (dwh/dwh123)"
	@echo "$(BLUE)=============================================================================$(NC)"

# =============================================================================
# Setup
# =============================================================================
init-env:
	@if [ ! -f $(ENV_FILE) ]; then \
		cp .env.example $(ENV_FILE); \
		echo "$(GREEN)Created $(ENV_FILE) from .env.example$(NC)"; \
		echo "$(YELLOW)Please edit $(ENV_FILE) with your actual values$(NC)"; \
	else \
		echo "$(YELLOW)$(ENV_FILE) already exists$(NC)"; \
	fi

# =============================================================================
# Build Commands
# =============================================================================
build:
	@echo "$(BLUE)Building Docker images...$(NC)"
	docker compose -f $(COMPOSE_FILE) build
	@echo "$(GREEN)Build complete!$(NC)"

build-no-cache:
	@echo "$(BLUE)Building Docker images (no cache)...$(NC)"
	docker compose -f $(COMPOSE_FILE) build --no-cache
	@echo "$(GREEN)Build complete!$(NC)"

# =============================================================================
# Service Commands
# =============================================================================
up:
	@echo "$(BLUE)Starting all services...$(NC)"
	docker compose -f $(COMPOSE_FILE) up -d
	@echo "$(GREEN)Services started!$(NC)"
	@echo ""
	@make status

down:
	@echo "$(BLUE)Stopping all services...$(NC)"
	docker compose -f $(COMPOSE_FILE) down
	@echo "$(GREEN)Services stopped!$(NC)"

restart:
	@echo "$(BLUE)Restarting all services...$(NC)"
	docker compose -f $(COMPOSE_FILE) restart
	@echo "$(GREEN)Services restarted!$(NC)"

status:
	@echo "$(BLUE)Service Status:$(NC)"
	@docker compose -f $(COMPOSE_FILE) ps

logs:
	docker compose -f $(COMPOSE_FILE) logs -f

# =============================================================================
# Individual Service Logs
# =============================================================================
airflow-logs:
	docker compose -f $(COMPOSE_FILE) logs -f airflow

spark-logs:
	docker compose -f $(COMPOSE_FILE) logs -f spark-master spark-worker

postgres-logs:
	docker compose -f $(COMPOSE_FILE) logs -f postgres

minio-logs:
	docker compose -f $(COMPOSE_FILE) logs -f minio

# =============================================================================
# Shell Access
# =============================================================================
airflow-shell:
	docker compose -f $(COMPOSE_FILE) exec airflow bash

spark-shell:
	docker compose -f $(COMPOSE_FILE) exec spark-master bash

postgres-shell:
	docker compose -f $(COMPOSE_FILE) exec postgres psql -U dwh -d dwh

# =============================================================================
# DBT Commands
# =============================================================================
dbt-run:
	docker compose -f $(COMPOSE_FILE) exec airflow bash -c "cd /opt/dbt && dbt run --profiles-dir /opt/dbt"

dbt-test:
	docker compose -f $(COMPOSE_FILE) exec airflow bash -c "cd /opt/dbt && dbt test --profiles-dir /opt/dbt"

dbt-docs:
	docker compose -f $(COMPOSE_FILE) exec airflow bash -c "cd /opt/dbt && dbt docs generate --profiles-dir /opt/dbt"
	@echo "$(GREEN)DBT docs generated at /opt/dbt/target$(NC)"

dbt-debug:
	docker compose -f $(COMPOSE_FILE) exec airflow bash -c "cd /opt/dbt && dbt debug --profiles-dir /opt/dbt"

# =============================================================================
# Spark Commands
# =============================================================================
spark-submit:
ifndef JOB
	@echo "$(RED)Error: JOB parameter required$(NC)"
	@echo "Usage: make spark-submit JOB=path/to/job.py"
else
	docker compose -f $(COMPOSE_FILE) exec spark-master \
		spark-submit --master spark://spark-master:7077 $(JOB)
endif

run-bc:
	@echo "$(BLUE)Running Business Central ingestion...$(NC)"
	docker compose -f $(COMPOSE_FILE) exec airflow \
		spark-submit --master spark://spark-master:7077 \
		/opt/spark/app/jobs/run_ingestion.py --source business_central

run-shopify:
	@echo "$(BLUE)Running Shopify ingestion...$(NC)"
	docker compose -f $(COMPOSE_FILE) exec airflow \
		spark-submit --master spark://spark-master:7077 \
		/opt/spark/app/jobs/run_ingestion.py --source shopify

run-sftp:
	@echo "$(BLUE)Running SFTP ingestion...$(NC)"
	docker compose -f $(COMPOSE_FILE) exec airflow \
		spark-submit --master spark://spark-master:7077 \
		/opt/spark/app/jobs/run_ingestion.py --source sftp

run-all:
	@echo "$(BLUE)Running all ingestion jobs...$(NC)"
	docker compose -f $(COMPOSE_FILE) exec airflow \
		spark-submit --master spark://spark-master:7077 \
		/opt/spark/app/jobs/run_ingestion.py --source all

# =============================================================================
# Cleanup Commands
# =============================================================================
clean:
	@echo "$(YELLOW)Stopping and removing containers...$(NC)"
	docker compose -f $(COMPOSE_FILE) down --remove-orphans
	@echo "$(GREEN)Cleanup complete!$(NC)"

clean-all:
	@echo "$(RED)WARNING: This will delete all data!$(NC)"
	@read -p "Are you sure? (y/N) " confirm && \
	if [ "$$confirm" = "y" ] || [ "$$confirm" = "Y" ]; then \
		docker compose -f $(COMPOSE_FILE) down -v --remove-orphans; \
		echo "$(GREEN)Full cleanup complete!$(NC)"; \
	else \
		echo "$(YELLOW)Cancelled$(NC)"; \
	fi

# =============================================================================
# Testing
# =============================================================================
test-connections:
	@echo "$(BLUE)Testing service connections...$(NC)"
	@echo ""
	@echo "$(YELLOW)Testing PostgreSQL...$(NC)"
	@docker compose -f $(COMPOSE_FILE) exec postgres pg_isready -U dwh && \
		echo "$(GREEN)PostgreSQL: OK$(NC)" || echo "$(RED)PostgreSQL: FAILED$(NC)"
	@echo ""
	@echo "$(YELLOW)Testing MinIO...$(NC)"
	@curl -sf http://localhost:9000/minio/health/live > /dev/null && \
		echo "$(GREEN)MinIO: OK$(NC)" || echo "$(RED)MinIO: FAILED$(NC)"
	@echo ""
	@echo "$(YELLOW)Testing Spark Master...$(NC)"
	@curl -sf http://localhost:8080 > /dev/null && \
		echo "$(GREEN)Spark Master: OK$(NC)" || echo "$(RED)Spark Master: FAILED$(NC)"
	@echo ""
	@echo "$(YELLOW)Testing Airflow...$(NC)"
	@curl -sf http://localhost:8088/health > /dev/null && \
		echo "$(GREEN)Airflow: OK$(NC)" || echo "$(RED)Airflow: FAILED$(NC)"

# =============================================================================
# Development Helpers
# =============================================================================
format:
	@echo "$(BLUE)Formatting Python code...$(NC)"
	black spark/ airflow/dags/
	isort spark/ airflow/dags/

lint:
	@echo "$(BLUE)Linting Python code...$(NC)"
	flake8 spark/ airflow/dags/
	pylint spark/ airflow/dags/

# =============================================================================
# Quick Start
# =============================================================================
quick-start: init-env build up
	@echo ""
	@echo "$(GREEN)=============================================================================$(NC)"
	@echo "$(GREEN)  DWH Platform is ready!$(NC)"
	@echo "$(GREEN)=============================================================================$(NC)"
	@echo ""
	@echo "Access the services at:"
	@echo "  - Airflow:    http://localhost:8088  (admin/admin)"
	@echo "  - Spark:      http://localhost:8080"
	@echo "  - MinIO:      http://localhost:9001  (admin/admin123456)"
	@echo "  - pgAdmin:    http://localhost:5050  (admin@dwh.local/admin123)"
	@echo ""
	@echo "Next steps:"
	@echo "  1. Edit .env file with your API credentials"
	@echo "  2. Open Airflow UI and enable the DAGs you want to run"
	@echo "  3. Trigger the ingestion DAGs manually or wait for schedule"
	@echo ""
