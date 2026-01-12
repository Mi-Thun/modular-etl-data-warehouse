-- models/staging/shopify/stg_shopify_products.sql
-- Staging model for Shopify products

{{
    config(
        materialized='view',
        schema='staging'
    )
}}

with source as (
    select * from {{ source('shopify', 'products') }}
),

staged as (
    select
        -- Primary key
        id as product_id,
        
        -- Product info
        title as product_title,
        body_html as description_html,
        vendor,
        product_type,
        handle as product_handle,
        
        -- Status
        status as product_status,
        published_at,
        
        -- Categorization
        tags,
        
        -- Timestamps
        created_at,
        updated_at,
        
        -- Metadata
        _loaded_at as loaded_at,
        current_timestamp as transformed_at
        
    from source
)

select * from staged
