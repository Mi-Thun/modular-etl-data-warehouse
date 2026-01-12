-- macros/clean_string.sql
-- String cleaning utilities

{% macro clean_string(column_name) %}
    trim(regexp_replace({{ column_name }}, '\s+', ' ', 'g'))
{% endmacro %}


{% macro to_snake_case(column_name) %}
    lower(regexp_replace({{ column_name }}, '([A-Z])', '_\1', 'g'))
{% endmacro %}


{% macro null_if_empty(column_name) %}
    nullif(trim({{ column_name }}), '')
{% endmacro %}
