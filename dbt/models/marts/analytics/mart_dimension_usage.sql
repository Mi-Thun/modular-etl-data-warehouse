{{
    config(
        materialized='table',
        schema='analytics',
        tags=['marts', 'dimensions', 'business_central']
    )
}}

-- Dimension usage metrics
with dimension_summary as (
    select * from {{ ref('int_dimension_analysis') }}
),

dimension_code_metrics as (
    select
        dimension_code,
        zone,
        count(distinct dimension_value_code) as unique_values,
        sum(dimension_set_count) as total_set_usage,
        sum(total_records) as total_records,
        avg(dimension_set_count) as avg_sets_per_value,
        max(dimension_set_count) as max_sets_for_single_value,
        current_timestamp as transformed_at
    from dimension_summary
    group by dimension_code, zone
)

select
    *,
    row_number() over (partition by zone order by total_set_usage desc) as usage_rank,
    case
        when total_set_usage >= 50000 then 'Critical'
        when total_set_usage >= 10000 then 'Very Important'
        when total_set_usage >= 1000 then 'Important'
        else 'Moderate'
    end as importance_level
from dimension_code_metrics
order by zone, usage_rank
