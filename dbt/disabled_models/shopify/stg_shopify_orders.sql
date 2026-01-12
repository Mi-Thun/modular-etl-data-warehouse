-- Staging model for Shopify Orders
-- Clean view of Shopify order data

{{
    config(
        materialized='view',
        tags=['staging', 'shopify']
    )
}}

with source as (
    select * from {{ source('staging_shopify', 'shopify_orders') }}
),

cleaned as (
    select
        id,
        order_id,
        order_number,
        email,
        created_at_source as order_created_at,
        updated_at_source as order_updated_at,
        total_price,
        subtotal_price,
        total_tax,
        total_discounts,
        currency,
        financial_status,
        fulfillment_status,
        zone,
        extracted_at,
        current_timestamp as transformed_at
    from source
)

select * from cleaned
