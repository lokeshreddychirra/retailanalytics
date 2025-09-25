{% macro cleanup_old_schemas() %}
    {% set legacy_schemas = ['BRONZE_BRONZE', 'BRONZE_SILVER', 'BRONZE_GOLD'] %}
    {% for schema_name in legacy_schemas %}
        {% do run_query('drop schema if exists ' ~ target.database ~ '."' ~ schema_name ~ '" cascade') %}
    {% endfor %}
{% endmacro %}
