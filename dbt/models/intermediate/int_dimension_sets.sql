{{
    config(
        materialized='table',
        tags=['intermediate', 'dimensions', 'business_central']
    )
}}

-- Dimension set hierarchy
with dimension_data as (
    select * from {{ ref('stg_bc_dimension_set_entries') }}
),

dimension_hierarchy as (
    select
        dimension_set_id,
        zone,
        count(*) as total_dimensions,
        string_agg(dimension_code || ': ' || coalesce(dimension_value_code, 'NULL'), ' | ' order by dimension_code) as dimension_combination,
        max(case when dimension_code = 'CLASS' then dimension_value_name end) as product_class,
        max(case when dimension_code = 'PROD-TYPE' then dimension_value_name end) as product_type,
        max(case when dimension_code = 'CHANNEL' then dimension_value_name end) as sales_channel,
        max(case when dimension_code = 'REGION' then dimension_value_name end) as region,
        max(case when dimension_code = 'SEASON' then dimension_value_name end) as season,
        max(extracted_at) as extracted_at,
        current_timestamp as transformed_at
    from dimension_data
    group by dimension_set_id, zone
)

select
    *,
    case
        when total_dimensions >= 6 then 'Very Complex (6+ dimensions)'
        when total_dimensions >= 4 then 'Complex (4-5 dimensions)'
        when total_dimensions >= 2 then 'Moderate (2-3 dimensions)'
        else 'Simple (1 dimension)'
    end as complexity_level
from dimension_hierarchy
