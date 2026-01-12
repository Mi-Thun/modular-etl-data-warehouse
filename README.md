# DWH Data Engineering Platform

A modern, configurable data engineering platform built with Apache Airflow, Apache Spark, MinIO, DBT, and PostgreSQL.

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         DATA ENGINEERING PLATFORM                                │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│  ┌───────────────┐  ┌───────────────┐  ┌───────────────┐                        │
│  │Business Central│  │  Shopify API  │  │  SFTP Server  │    DATA SOURCES       │
│  │  (13 entities) │  │ (44 entities) │  │  (4 reports)  │                        │
│  └───────┬───────┘  └───────┬───────┘  └───────┬───────┘                        │
│          │                  │                  │                                 │
│          └──────────────────┼──────────────────┘                                 │
│                             ▼                                                    │
│  ┌─────────────────────────────────────────────────────────────────┐            │
│  │                    APACHE AIRFLOW (Orchestration)                │            │
│  │  • Configurable DAGs with entity-level toggles                  │            │
│  │  • Scheduled ingestion & transformation                         │            │
│  │  • Spark job submission                                         │            │
│  └─────────────────────────────────────────────────────────────────┘            │
│                             │                                                    │
│                             ▼                                                    │
│  ┌─────────────────────────────────────────────────────────────────┐            │
│  │                    APACHE SPARK (Processing)                     │            │
│  │  • Distributed data extraction                                  │            │
│  │  • API connectors with retry logic                              │            │
│  │  • File processing with chunking                                │            │
│  └─────────────────────────────────────────────────────────────────┘            │
│                             │                                                    │
│                             ▼                                                    │
│  ┌─────────────────────────────────────────────────────────────────┐            │
│  │                 MinIO (Data Lake)                               │
│  │                   ┌──────────┐                                  │
│  │                   │   raw/   │                                  │
│  │                   └──────────┘                                  │
│  └─────────────────────────────────────────────────────────────────┘            │
│                             │                                                    │
│                             ▼                                                    │
│  ┌─────────────────────────────────────────────────────────────────┐            │
│  │                         DBT (Transform)                          │            │
│  │   staging → intermediate → marts                                │            │
│  └─────────────────────────────────────────────────────────────────┘            │
│                             │                                                    │
│                             ▼                                                    │
│  ┌─────────────────────────────────────────────────────────────────┐            │
│  │                    PostgreSQL + pgAdmin                          │            │
│  │                    (Data Warehouse)                              │            │
│  └─────────────────────────────────────────────────────────────────┘            │
│                                                                                  │
└─────────────────────────────────────────────────────────────────────────────────┘
```

## 🚀 Quick Start

### 2. Build and Start

```bash
# Build and start all services
make quick-start

# OR manually:
make build
make up
```

### 3. Access Services

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow** | http://localhost:8088 | admin / admin123456 |
| **Spark Master** | http://localhost:8080 | - |
| **MinIO Console** | http://localhost:9001 | admin / admin123456 |
| **pgAdmin** | http://localhost:5050 | admin@dwh.local / admin123 |
| **PostgreSQL** | localhost:5432 | dwh / dwh123 |

## 📊 Data Sources

### 1. Business Central (13 entities)

| Entity | Incremental | Description |
|--------|-------------|-------------|
| `dimension_set_entries` | No | Dimension set entries |
| `inventory_test1` | No | Inventory test 1 |
| `inventory_test2` | No | Inventory test 2 |
| `item_cards` | No | Item master data |
| `item_categories` | No | Item categories |
| `item_ledger_entries` | **Yes** | Item transactions |
| `locations` | No | Warehouse locations |
| `pa_pbi_customers` | No | Customer master |
| `pa_pbi_dimension_defaults` | No | Dimension defaults |
| `pa_pbi_purch_order_lne` | No | Purchase order lines |
| `pa_pbi_sales_credits_hdr` | **Yes** | Sales credit headers |
| `pa_pbi_sales_credits_lne` | **Yes** | Sales credit lines |
| `pa_pbi_sales_lines` | No | Sales lines |

### 2. Shopify API (44 entities)

Organized by module:
- **Discount** (8 entities) - Discount codes, applications, orders
- **Fulfillment** (9 entities) - Order fulfillments, tracking
- **Inventory** (7 entities) - Products, variants, stock levels
- **Sales** (13 entities) - Orders, addresses, pricing
- **Payment** (5 entities) - Transactions, payment orders
- **Price** (2 entities) - Price lists, ranges

### 3. SFTP Reports (4 reports)

| Report | Description |
|--------|-------------|
| `order_report` | Daily order summary |
| `sales_report` | Sales by product |
| `velocity_report` | Inventory velocity |
| `sales_by_country_report` | Sales by geography |


## 🛠️ Makefile Commands

```bash
# Setup
make init-env          # Create .env from template
make build             # Build Docker images
make quick-start       # Full setup and start

# Services
make up                # Start all services
make down              # Stop all services
make restart           # Restart all services
make status            # Show service status
make logs              # View all logs

# Shell access
make airflow-shell     # Bash in Airflow container
make spark-shell       # Bash in Spark container
make postgres-shell    # psql shell

# DBT
make dbt-run           # Run all DBT models

# Cleanup
make clean             # Remove containers
make clean-all         # Remove containers + volumes (DATA LOSS!)

# Restart specific service
docker compose restart airflow

# Access PostgreSQL directly
make postgres-shell
```



### Phase 1: Data Ingestion (Airflow DAG)

```
┌─────────────────────────────────────────────────────────────────────┐
│                     EXTERNAL DATA SOURCES                            │
├─────────────────────────────────────────────────────────────────────┤
│  • Business Central API (dimension_set_entries, item_cards, etc.)   │
│  • Shopify API (orders, products, customers)                        │
│  • SFTP Server (CSV/Excel reports)                                  │
└─────────────────────────────────────────────────────────────────────┘
                              ↓
                    [Airflow Ingestion DAG]
                   (business_central_ingestion)
                              ↓
                    [bc_extractor.py]
                    Dual Storage Write:
                              ↓
        ┌─────────────────────┴─────────────────────┐
        ↓                                           ↓
┌──────────────────┐                    ┌──────────────────────────┐
│  MinIO Storage   │                    │  PostgreSQL Database     │
│  Bucket: raw     │                    │                          │
├──────────────────┤                    ├──────────────────────────┤
│ JSON Files:      │                    │ Schema: raw              │
│ raw/             │                    │ Table: api_data          │
│   business_      │                    │ (JSONB storage)          │
│   central/       │                    │                          │
│     dimension_   │                    │ Schema: staging          │
│     set_entries/ │                    │ Table: bc_dimension_     │
│       20251229_  │                    │        set_entries       │
│       153233.json│                    │ (Flattened relational)   │
│                  │                    │                          │
│ ✓ Immutable      │                    │ ✓ Queryable              │
│ ✓ Backup/Audit   │                    │ ✓ Indexed                │
│ ✓ Re-processing  │                    │ ✓ Fast access            │
└──────────────────┘                    └──────────────────────────┘
```
---

### Phase 2: dbt Transformations

```
┌─────────────────────────────────────────────────────────────────────┐
│                  PostgreSQL Database (dwh)                          │
└─────────────────────────────────────────────────────────────────────┘

LAYER 1: STAGING TABLES (Created by Extractors)
┌──────────────────────────────────────────────────────────────────┐
│ Schema: staging                                                  │
├──────────────────────────────────────────────────────────────────┤
│ • staging.bc_dimension_set_entries  (TABLE - flattened from JSON)│
│ • staging.bc_item_cards             (TABLE)                      │
└──────────────────────────────────────────────────────────────────┘
                              ↓
                    [dbt Transformation DAG]
                   (dbt_run_business_central)
                              ↓
LAYER 2: dbt STAGING MODELS (Views on staging tables)
┌──────────────────────────────────────────────────────────────────┐
│ Schema: staging                                                   │
├──────────────────────────────────────────────────────────────────┤
│ • staging.stg_bc_dimension_set_entries  (VIEW)                   │
│ • staging.stg_bc_item_cards            (VIEW)                    │
│ • staging.stg_shopify_orders           (VIEW)                    │
│                                                                   │
│ Purpose: Clean, standardize, add transformed_at timestamp        │
│ Materialization: VIEW (no data storage)                          │
└──────────────────────────────────────────────────────────────────┘
                              ↓
LAYER 3: INTERMEDIATE MODELS (Business Logic)
┌──────────────────────────────────────────────────────────────────┐
│ Schema: intermediate                                              │
├──────────────────────────────────────────────────────────────────┤
│ • intermediate.int_dimension_analysis   (TABLE)                  │
│ • intermediate.int_dimension_sets       (TABLE)                  │
│                                                                   │
│ Purpose: Join multiple sources, apply business rules             │
│ Materialization: TABLE (data physically stored)                  │
│ Example: Combine Shopify + BC sales, aggregate dimensions        │
└──────────────────────────────────────────────────────────────────┘
                              ↓
LAYER 4: MARTS MODELS (Analytics Ready)
┌──────────────────────────────────────────────────────────────────┐
│ Schema: analytics (configured as schema='analytics')              │
├──────────────────────────────────────────────────────────────────┤
│ • analytics.mart_dimension_usage        (TABLE)                  │
│ • analytics.mart_dimension_quality      (TABLE)                  │
│                                                                   │
│ Purpose: Final aggregations for BI tools, KPIs, dashboards       │
│ Materialization: TABLE (optimized for queries)                   │
│ Used by: Tableau, Power BI, Metabase, etc.                       │
└──────────────────────────────────────────────────────────────────┘
```

---

1. **Ingestion DAG** already saves flattened data to `staging.bc_*` tables
2. **dbt** reads from `staging.bc_*` tables (NOT from raw.api_data)
3. **dbt staging models** create VIEWS on top of `staging.bc_*` tables
4. **dbt intermediate models** create TABLES from staging views
5. **dbt marts models** create TABLES from intermediate tables

---

## PostgreSQL Schema Organization

```
dwh (database)
│
├── raw schema
│   └── api_data (TABLE)
│       • Complete JSON from APIs
│       • Used for debugging, re-processing
│       • dbt does NOT read from here
│
├── staging schema
│   ├── bc_dimension_set_entries (TABLE) ← Created by bc_extractor
│   ├── bc_item_cards (TABLE)            ← Created by bc_extractor
│   ├── stg_bc_dimension_set_entries (VIEW) ← Created by dbt
│   └── stg_bc_item_cards (VIEW)            ← Created by dbt
│
├── intermediate schema
│   ├── int_dimension_analysis (TABLE)   ← Created by dbt
│   └── int_dimension_sets (TABLE)       ← Created by dbt
│
└── analytics schema (marts layer)
    ├── mart_dimension_usage (TABLE)     ← Created by dbt
    └── mart_dimension_quality (TABLE)   ← Created by dbt
```

---

## Summary: Complete Data Journey

```
1. API Call
   └─> Business Central API returns JSON

2. Ingestion (bc_extractor.py)
   ├─> Save to MinIO: raw/business_central/dimension_set_entries/20251229.json
   ├─> Save to PostgreSQL: raw.api_data (JSONB)
   └─> Save to PostgreSQL: staging.bc_dimension_set_entries (Flattened TABLE)

3. dbt Staging Layer
   └─> Create VIEW: staging.stg_bc_dimension_set_entries
       (Reads from staging.bc_dimension_set_entries TABLE)

4. dbt Intermediate Layer
   └─> Create TABLE: intermediate.int_dimension_analysis
       (Reads from staging.stg_bc_dimension_set_entries VIEW)

5. dbt Marts Layer
   └─> Create TABLE: analytics.mart_dimension_usage
       (Reads from intermediate.int_dimension_analysis TABLE)

6. BI Tools
   └─> Query analytics.mart_dimension_usage TABLE
```

**Key Point:** MinIO only stores raw ingestion data. All transformations (staging views, intermediate, marts) exist only in PostgreSQL!




API → bc_extractor.py → MinIO raw + PostgreSQL raw + PostgreSQL staging.bc_*
                                                              ↓
                                                    dbt reads from here
                                                              ↓
                                      staging.stg_* (views) → intermediate.* (tables) → analytics.* (tables)



## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                             │
├─────────────────────────────────────────────────────────────────┤
│  • Microsoft Business Central (API)                             │
│  • Shopify (API)                                                │
│  • SFTP File Reports                                            │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                   ORCHESTRATION LAYER                           │
│                   Apache Airflow (DAGs)                         │
├─────────────────────────────────────────────────────────────────┤
│  • business_central_ingestion                                   │
│  • shopify_ingestion                                            │
│  • sftp_ingestion                                               │
│  • dbt_run_business_central                                     │
│  • dbt_run_shopify                                              │
│  • dbt_run_sftp                                                 │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                    STORAGE LAYER                                │
├──────────────────────────┬──────────────────────────────────────┤
│   MinIO (Data Lake)      │    PostgreSQL (Database)             │
│   • Raw JSON files       │    • raw schema (JSON storage)       │
│   • Versioned data       │    • staging schema (flattened)      │
│   • Backup & recovery    │    • analytics schema (analytics)    │
└──────────────────────────┴──────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                 TRANSFORMATION LAYER                            │
│                        dbt (Data Build Tool)                    │
├─────────────────────────────────────────────────────────────────┤
│  • Staging models (cleaning & standardization)                  │
│  • Intermediate models (business logic)                         │
│  • Marts models (analytics-ready tables)                        │
└─────────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                    CONSUMPTION LAYER                            │
│              Analytics & Business Intelligence                  │
└─────────────────────────────────────────────────────────────────┘
```

## Data Flow - Detailed Steps

### 1. Data Ingestion (Airflow DAGs)

#### Business Central Ingestion (`business_central_ingestion`)

**Schedule:** Daily at 6:00 AM  
**Purpose:** Extract data from Microsoft Business Central API

**Flow:**
1. **Authentication:**
   - Get OAuth2 token from Microsoft
   - Token stored for API requests

2. **For each entity (e.g., dimension_set_entries):**
   - Check if enabled via Airflow Variable or DAG params
   - Call BC API endpoint (e.g., `/DimensionSetEntries`)
   - Handle pagination (fetch all pages)
   - Add metadata (`_source`, `_entity`, `_zone`, `_extracted_at`)

3. **Dual Storage:**
   - **MinIO:** Save complete JSON to `s3://raw/business_central/{entity}/{timestamp}.json`
   - **PostgreSQL Raw:** Insert into `raw.api_data` table
   - **PostgreSQL Staging:** Flatten and insert into `staging.bc_{entity}` table

4. **Log Completion:**
   - Task completes and triggers `log_completion` task
   - Downstream dbt transformations can now run

**Code Location:** 
- DAG: `airflow/dags/ingestion/business_central_dag.py`
- Extractor: `airflow/dags/utils/bc_extractor.py`


### 2. Data Storage

#### MinIO (Object Storage)

**Bucket Structure:**
```
raw/
├── business_central/
│   ├── dimension_set_entries/
│   │   └── 2025-12-29_153233.json
│   ├── item_cards/
│   └── locations/
├── shopify/
│   ├── orders/
│   └── products/
└── sftp/
    └── reports/
```

**Purpose:**
- Long-term data lake storage
- Complete JSON records with all fields
- Versioned by timestamp
- Backup and recovery
- Raw data for re-processing


### 3. Data Transformation (dbt)

#### dbt DAGs

**Business Central Transformation (`dbt_run_business_central`)**

**Schedule:** Daily at 9:00 AM (after ingestion)

**Flow:**
1. **Wait for Ingestion:**
   - ExternalTaskSensor waits for `business_central_ingestion.log_completion`
   - Uses `execution_date_fn` to find most recent successful run
   - Timeout: 1 hour

2. **Check if Enabled:**
   - Check Airflow Variable `dbt_bc_enabled` (default: true)
   - Branch to either run or skip dbt

3. **Run dbt:**
   ```bash
   /home/airflow/.local/bin/dbt run \
     --profiles-dir /opt/dbt \
     --select tag:business_central \
     --target prod
   ```

5. **Complete:**
   - Mark task as complete
   - Data ready for analytics

**Code Location:**
- DAG: `airflow/dags/transformation/dbt_transformation_dags.py`
- Models: `dbt/models/staging/business_central/`

#### dbt Models Structure

```
dbt/models/
├── staging/                    # Layer 1: 1:1 with source tables (VIEWS)
│   ├── business_central/
│   │   ├── stg_bc_dimension_set_entries.sql
│   │   ├── stg_bc_item_cards.sql
│   │   └── stg_bc_locations.sql
│   ├── shopify/
│   └── sftp/
│
├── intermediate/               # Layer 2: Business logic (TABLES)
│   ├── int_combined_sales.sql      # Combines multiple staging models
│   └── int_inventory_summary.sql   # Aggregates inventory data
│
└── marts/                      # Layer 3: Analytics-ready (TABLES)
    ├── sales/
    │   └── mart_daily_sales.sql        # Final sales metrics
    └── inventory/
        └── mart_inventory_health.sql   # Inventory KPIs
```

**Data Flow:**
```
API → MinIO (raw JSON) ─┐
                        ├→ PostgreSQL staging schema (tables)
                        │     ↓
                        │  dbt staging models (views)
                        │     ↓
                        │  dbt intermediate models (tables)
                        │     ↓
                        │  dbt analytics models (tables)
                        │
MinIO is NOT used for transformed data →
All transformations happen in PostgreSQL
```

### How Intermediate and Marts Models Work

#### Layer 1: Staging Models (Views)
- **Purpose:** Clean and standardize source data
- **Materialization:** Views (no data storage, just SQL queries)
- **Location:** PostgreSQL `staging` schema
- **Example:** `staging.stg_bc_dimension_set_entries`

#### Layer 2: Intermediate Models (Tables)
- **Purpose:** Apply business logic, join multiple sources
- **Materialization:** Tables (data is physically stored)
- **Location:** PostgreSQL `intermediate` schema
- **When to use:**
  - Joining multiple staging models
  - Complex calculations used by multiple marts
  - Reusable transformations

#### Layer 3: Marts Models (Tables)
- **Purpose:** Final analytics-ready datasets for BI tools
- **Materialization:** Tables (optimized for queries)
- **Location:** PostgreSQL `marts` schema (organized by domain)
- **When to use:**
  - Final aggregations for dashboards
  - Department-specific views (sales, finance, inventory)
  - KPIs and metrics

## Project Structure

```
dwh-data-engineering/
├── docker-compose.yml              # All services definition
├── Makefile                        # Common commands
├── README.md                       # Project overview
├── PROJECT_FLOW.md                 # This file
│
├── airflow/
│   ├── dags/
│   │   ├── ingestion/              # Data extraction DAGs
│   │   │   ├── business_central_dag.py
│   │   │   ├── shopify_dag.py
│   │   │   └── sftp_dag.py
│   │   ├── transformation/         # dbt transformation DAGs
│   │   │   └── dbt_transformation_dags.py
│   │   └── utils/                  # Helper modules
│   │       ├── bc_extractor.py     # Business Central extraction logic
│   │       └── sftp_extractor.py   # SFTP extraction logic
│   ├── config/                     # Airflow configuration
│   └── plugins/                    # Custom Airflow plugins
│
├── dbt/
│   ├── dbt_project.yml             # dbt project config
│   ├── profiles.yml                # Database connections
│   ├── models/
│   │   ├── staging/                # Staging models
│   │   ├── intermediate/           # Intermediate models
│   │   └── marts/                  # Analytics marts
│   ├── macros/                     # Reusable SQL functions
│   ├── tests/                      # Data quality tests
│   └── seeds/                      # Static reference data
│
├── infrastructure/
│   └── docker/                     # Dockerfiles and requirements
│
└── scripts/
    ├── init.sql                    # Database initialization
    └── pgadmin-servers.json        # pgAdmin config
```

