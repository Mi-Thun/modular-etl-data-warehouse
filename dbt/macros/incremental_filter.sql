-- macros/incremental_filter.sql
-- Helper macro for incremental filters

{% macro incremental_filter(column_name, lookback_days=3) %}
    {% if is_incremental() %}
        {{ column_name }} > (
            select coalesce(
                max({{ column_name }}) - interval '{{ lookback_days }} days',
                '1900-01-01'::timestamp
            )
            from {{ this }}
        )
    {% else %}
        true
    {% endif %}
{% endmacro %}


{% macro get_max_loaded_at(source_table) %}
    {% if is_incremental() %}
        (select max(loaded_at) from {{ this }})
    {% else %}
        '1900-01-01'::timestamp
    {% endif %}
{% endmacro %}
