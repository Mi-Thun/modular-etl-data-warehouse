-- Staging model for SFTP Order Report

{{
    config(
        materialized='view',
        tags=['staging', 'sftp']
    )
}}

with source as (
    select * from {{ source('staging_sftp', 'sftp_order_report') }}
),

cleaned as (
    select
        id,
        product_title,
        product_type,
        date as order_date,
        order_id,
        pos_location_name,
        shipping_zip,
        shipping_country,
        shipping_state_code,
        sales_channel,
        shop_domain,
        total_sales,
        ordered_quantity,
        extract_date,
        zone,
        extracted_at,
        current_timestamp as transformed_at
    from source
)

select * from cleaned
