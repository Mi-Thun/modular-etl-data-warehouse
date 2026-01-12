{{
    config(
        materialized='table',
        schema='analytics',
        tags=['marts', 'dimensions', 'business_central']
    )
}}

-- Dimension set quality metrics
with dimension_sets as (
    select * from {{ ref('int_dimension_sets') }}
)

select
    dimension_set_id,
    zone,
    total_dimensions,
    complexity_level,
    dimension_combination,
    product_class,
    product_type,
    sales_channel,
    region,
    season,
    extracted_at,
    transformed_at,
    (current_date - extracted_at::date) as days_since_extraction,
    case
        when days_since_extraction = 0 then 'Fresh (Today)'
        when days_since_extraction <= 7 then 'Current (This Week)'
        else 'Older'
    end as freshness_status,
    least(100, (total_dimensions * 15))::int as quality_score
from (
    select *, (current_date - extracted_at::date) as days_since_extraction
    from dimension_sets
) t
order by quality_score desc
