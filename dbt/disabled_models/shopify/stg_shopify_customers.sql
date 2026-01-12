-- models/staging/shopify/stg_shopify_customers.sql
-- Staging model for Shopify customers

{{
    config(
        materialized='view',
        schema='staging'
    )
}}

with source as (
    select * from {{ source('shopify', 'customers') }}
),

staged as (
    select
        -- Primary key
        id as customer_id,
        
        -- Customer info
        email,
        first_name,
        last_name,
        concat(first_name, ' ', last_name) as full_name,
        phone,
        
        -- Address
        default_address->>'address1' as address_line_1,
        default_address->>'address2' as address_line_2,
        default_address->>'city' as city,
        default_address->>'province' as province,
        default_address->>'country' as country,
        default_address->>'zip' as postal_code,
        
        -- Status
        state as customer_state,
        verified_email as is_email_verified,
        accepts_marketing,
        
        -- Stats
        orders_count,
        total_spent::decimal as total_spent,
        
        -- Tags
        tags as customer_tags,
        
        -- Timestamps
        created_at,
        updated_at,
        
        -- Metadata
        _loaded_at as loaded_at,
        current_timestamp as transformed_at
        
    from source
)

select * from staged
