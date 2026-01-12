-- =============================================================================
-- DWH Data Engineering - PostgreSQL Initialization Script
-- =============================================================================

-- Create schemas
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS logs;

-- =============================================================================
-- Metabase Database (for Metabase application data)
-- =============================================================================
CREATE DATABASE metabase;

-- =============================================================================
-- Import History Tables (for tracking ETL jobs)
-- =============================================================================

-- Import configuration table
CREATE TABLE IF NOT EXISTS logs.import_config (
    id SERIAL PRIMARY KEY,
    source_name VARCHAR(100) NOT NULL,
    entity_name VARCHAR(255) NOT NULL,
    is_enabled BOOLEAN DEFAULT TRUE,
    is_incremental BOOLEAN DEFAULT FALSE,
    last_run_at TIMESTAMP,
    last_success_at TIMESTAMP,
    last_value VARCHAR(255),
    schedule_interval VARCHAR(50),
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    UNIQUE(source_name, entity_name)
);

-- =============================================================================
-- Raw Data Tables (for storing API responses)
-- =============================================================================

-- Generic raw data table for JSON storage
CREATE TABLE IF NOT EXISTS raw.api_data (
    id SERIAL PRIMARY KEY,
    source_name VARCHAR(100) NOT NULL,
    entity_name VARCHAR(255) NOT NULL,
    record_id VARCHAR(255),
    data JSONB NOT NULL,
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW(),
    UNIQUE(source_name, entity_name, record_id)
);

CREATE INDEX IF NOT EXISTS idx_raw_api_data_source ON raw.api_data(source_name, entity_name);
CREATE INDEX IF NOT EXISTS idx_raw_api_data_extracted ON raw.api_data(extracted_at);

-- =============================================================================
-- Business Central Staging Tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS staging.bc_dimension_set_entries (
    id SERIAL PRIMARY KEY,
    dimension_set_id BIGINT,
    dimension_code VARCHAR(50),
    dimension_value_code VARCHAR(50),
    dimension_value_name VARCHAR(255),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.bc_item_cards (
    id SERIAL PRIMARY KEY,
    no VARCHAR(50),
    description VARCHAR(255),
    type VARCHAR(50),
    base_unit_of_measure VARCHAR(50),
    inventory INT,
    unit_cost DECIMAL(18,4),
    unit_price DECIMAL(18,4),
    vendor_no VARCHAR(50),
    item_category_code VARCHAR(50),
    blocked BOOLEAN,
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.bc_item_ledger_entries (
    id SERIAL PRIMARY KEY,
    entry_no BIGINT UNIQUE,
    item_no VARCHAR(50),
    posting_date DATE,
    entry_type VARCHAR(50),
    document_no VARCHAR(50),
    description VARCHAR(255),
    location_code VARCHAR(50),
    quantity DECIMAL(18,4),
    invoiced_quantity DECIMAL(18,4),
    remaining_quantity DECIMAL(18,4),
    cost_amount_actual DECIMAL(18,4),
    sales_amount_actual DECIMAL(18,4),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.bc_locations (
    id SERIAL PRIMARY KEY,
    code VARCHAR(50),
    name VARCHAR(255),
    address VARCHAR(255),
    city VARCHAR(100),
    country_region_code VARCHAR(10),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.bc_pa_pbi_customers (
    id SERIAL PRIMARY KEY,
    no VARCHAR(50),
    name VARCHAR(255),
    address VARCHAR(255),
    city VARCHAR(100),
    country_region_code VARCHAR(10),
    email VARCHAR(255),
    phone_no VARCHAR(50),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

-- =============================================================================
-- Shopify Staging Tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS staging.shopify_orders (
    id SERIAL PRIMARY KEY,
    order_id BIGINT,
    order_number VARCHAR(50),
    email VARCHAR(255),
    created_at_source TIMESTAMP,
    updated_at_source TIMESTAMP,
    total_price DECIMAL(18,4),
    subtotal_price DECIMAL(18,4),
    total_tax DECIMAL(18,4),
    total_discounts DECIMAL(18,4),
    currency VARCHAR(10),
    financial_status VARCHAR(50),
    fulfillment_status VARCHAR(50),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.shopify_order_line_items (
    id SERIAL PRIMARY KEY,
    line_item_id BIGINT,
    order_id BIGINT,
    product_id BIGINT,
    variant_id BIGINT,
    title VARCHAR(255),
    quantity INT,
    price DECIMAL(18,4),
    total_discount DECIMAL(18,4),
    sku VARCHAR(100),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.shopify_products (
    id SERIAL PRIMARY KEY,
    product_id BIGINT,
    title VARCHAR(255),
    vendor VARCHAR(255),
    product_type VARCHAR(100),
    status VARCHAR(50),
    created_at_source TIMESTAMP,
    updated_at_source TIMESTAMP,
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.shopify_inventory_items (
    id SERIAL PRIMARY KEY,
    inventory_item_id BIGINT,
    sku VARCHAR(100),
    cost DECIMAL(18,4),
    tracked BOOLEAN,
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.shopify_inventory_levels (
    id SERIAL PRIMARY KEY,
    inventory_item_id BIGINT,
    location_id BIGINT,
    available INT,
    updated_at_source TIMESTAMP,
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

-- =============================================================================
-- SFTP Report Staging Tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS staging.sftp_order_report (
    id SERIAL PRIMARY KEY,
    product_title VARCHAR(255),
    product_type VARCHAR(100),
    date DATE,
    order_id BIGINT,
    pos_location_name VARCHAR(255),
    shipping_zip VARCHAR(50),
    shipping_country VARCHAR(100),
    shipping_state_code VARCHAR(10),
    sales_channel VARCHAR(100),
    shop_domain VARCHAR(255),
    total_sales DECIMAL(18,4),
    ordered_quantity INT,
    extract_date VARCHAR(10),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.sftp_sales_report (
    id SERIAL PRIMARY KEY,
    product_title VARCHAR(255),
    product_type VARCHAR(100),
    date DATE,
    month VARCHAR(20),
    shop_name VARCHAR(255),
    total_sales DECIMAL(18,4),
    ordered_quantity INT,
    extract_date VARCHAR(10),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.sftp_velocity_report (
    id SERIAL PRIMARY KEY,
    product_title VARCHAR(255),
    product_status VARCHAR(50),
    inventory_quantity INT,
    product_id VARCHAR(50),
    shop_name VARCHAR(255),
    extract_date VARCHAR(10),
    zone VARCHAR(50),
    extracted_at TIMESTAMP DEFAULT NOW()
);

-- =============================================================================
-- Initialize Import Config for all entities
-- =============================================================================

-- Business Central entities
INSERT INTO logs.import_config (source_name, entity_name, is_enabled, is_incremental) VALUES
    ('business_central', 'dimension_set_entries', true, false),
    ('business_central', 'inventory_test1', true, false),
    ('business_central', 'inventory_test2', true, false),
    ('business_central', 'item_cards', true, false),
    ('business_central', 'item_categories', true, false),
    ('business_central', 'item_ledger_entries', true, true),
    ('business_central', 'locations', true, false),
    ('business_central', 'pa_pbi_customers', true, false),
    ('business_central', 'pa_pbi_dimension_defaults', true, false),
    ('business_central', 'pa_pbi_purch_order_lne', true, false),
    ('business_central', 'pa_pbi_sales_credits_hdr', true, true),
    ('business_central', 'pa_pbi_sales_credits_lne', true, true),
    ('business_central', 'pa_pbi_sales_lines', true, false)
ON CONFLICT (source_name, entity_name) DO NOTHING;

-- Shopify entities
INSERT INTO logs.import_config (source_name, entity_name, is_enabled, is_incremental) VALUES
    ('shopify', 'discount_codes_combines_with', true, false),
    ('shopify', 'discount_order_list', true, false),
    ('shopify', 'discount_application_list', true, false),
    ('shopify', 'discount_code_list', true, false),
    ('shopify', 'order_fulfillment_list', true, false),
    ('shopify', 'order_fulfillment_location_list', true, false),
    ('shopify', 'order_line_item_list', true, false),
    ('shopify', 'discount_code_total_sales_list', true, false),
    ('shopify', 'fulfillment_order_fulfillment_list', true, false),
    ('shopify', 'orders_fulfillment_location_list', true, false),
    ('shopify', 'orders_fulfillment_orders_list', true, false),
    ('shopify', 'orders_fulfillment_service_list', true, false),
    ('shopify', 'fulfillment_orders_line_items_list', true, false),
    ('shopify', 'orders_fulfillments_list', true, false),
    ('shopify', 'orders_line_items_list', true, false),
    ('shopify', 'fulfillment_orders_list', true, false),
    ('shopify', 'orders_fulfillments_tracking_info_list', true, false),
    ('shopify', 'inventory_items_list', true, false),
    ('shopify', 'inventory_item_level_list', true, false),
    ('shopify', 'inventory_items_inventory_levels_location_list', true, false),
    ('shopify', 'inventory_items_inventory_levels_quantities_list', true, false),
    ('shopify', 'products_list', true, false),
    ('shopify', 'product_variants_list', true, false),
    ('shopify', 'product_variants_fulfillment_service_location_list', true, false),
    ('shopify', 'orders_billing_address_list', true, false),
    ('shopify', 'orders_channel_information_channel_definition_list', true, false),
    ('shopify', 'orders_channel_information_list', true, false),
    ('shopify', 'orders_line_items_discounted_unit_price_set_list', true, false),
    ('shopify', 'draft_orders_order_list', true, false),
    ('shopify', 'orders_fulfillments_location_list', true, false),
    ('shopify', 'sales_orders_line_items_list', true, false),
    ('shopify', 'sales_orders_fulfillments_list', true, false),
    ('shopify', 'sales_orders_list', true, false),
    ('shopify', 'orders_line_items_original_unit_price_set_list', true, false),
    ('shopify', 'orders_current_total_price_set_list', true, false),
    ('shopify', 'orders_shipping_address_list', true, false),
    ('shopify', 'orders_line_items_total_discount_set_list', true, false),
    ('shopify', 'payment_order_line_item_list', true, false),
    ('shopify', 'payment_order_list', true, false),
    ('shopify', 'payment_order_transaction_list', true, false),
    ('shopify', 'payment_product_list', true, false),
    ('shopify', 'payment_transaction_list', true, false),
    ('shopify', 'price_inventory_price_range_list', true, false),
    ('shopify', 'price_product_list', true, false)
ON CONFLICT (source_name, entity_name) DO NOTHING;

-- SFTP entities
INSERT INTO logs.import_config (source_name, entity_name, is_enabled, is_incremental) VALUES
    ('sftp', 'order_report', true, false),
    ('sftp', 'sales_report', true, false),
    ('sftp', 'velocity_report', true, false),
    ('sftp', 'sales_by_country_report', true, false)
ON CONFLICT (source_name, entity_name) DO NOTHING;

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA raw TO dwh;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA staging TO dwh;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA intermediate TO dwh;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA marts TO dwh;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA logs TO dwh;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA raw TO dwh;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA staging TO dwh;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA intermediate TO dwh;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA marts TO dwh;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA logs TO dwh;

-- Success message
DO $$ BEGIN RAISE NOTICE 'DWH Database initialized successfully!'; END $$;
