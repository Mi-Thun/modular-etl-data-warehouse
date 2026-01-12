{{
    config(
        materialized='table',
        tags=['intermediate', 'dimensions', 'business_central']
    )
}}

-- Dimension analysis
with dimension_data as (
    select * from {{ ref('stg_bc_dimension_set_entries') }}
),

dimension_summary as (
    select
        dimension_code,
        dimension_value_code,
        dimension_value_name,
        zone,
        count(distinct dimension_set_id) as dimension_set_count,
        count(*) as total_records,
        min(extracted_at) as first_seen,
        max(extracted_at) as last_seen,
        current_timestamp as transformed_at
    from dimension_data
    group by dimension_code, dimension_value_code, dimension_value_name, zone
)

select
    *,
    (current_date - first_seen::date) as days_in_use,
    case
        when dimension_set_count >= 1000 then 'Very High Usage'
        when dimension_set_count >= 100 then 'High Usage'
        when dimension_set_count >= 10 then 'Medium Usage'
        else 'Low Usage'
    end as usage_category
from dimension_summary
