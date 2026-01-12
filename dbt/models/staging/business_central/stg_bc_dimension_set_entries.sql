-- Staging model for Business Central Dimension Set Entries

{{
    config(
        materialized='view',
        tags=['staging', 'business_central']
    )
}}

with source as (
    select * from {{ source('staging_bc', 'bc_dimension_set_entries') }}
),

cleaned as (
    select
        dimension_set_id,
        dimension_code,
        dimension_value_code,
        dimension_value_id,
        dimension_name,
        dimension_value_name,
        zone,
        extracted_at,
        ingestion_timestamp,
        current_timestamp as transformed_at
    from source
)

select * from cleaned
