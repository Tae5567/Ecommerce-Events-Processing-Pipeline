-- macros/generate_surrogate_key.sql
-- Thin wrapper: prefers dbt_utils if installed, falls back to native MD5.
{% macro generate_surrogate_key(field_list) %}
    {% if modules.dbt_utils is defined %}
        {{ dbt_utils.generate_surrogate_key(field_list) }}
    {% else %}
        TO_HEX(MD5(CONCAT(
            {% for field in field_list %}
                COALESCE(CAST({{ field }} AS STRING), '')
                {% if not loop.last %}, '|', {% endif %}
            {% endfor %}
        )))
    {% endif %}
{% endmacro %}
