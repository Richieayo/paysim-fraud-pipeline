{#- Publish: replace each live mart with its validated shadow copy (metadata-only, near-instant) -#}
{% macro promote_from_shadow(models) %}
    {% for m in models %}
        {% set sql %}
            create or replace table `{{ target.database }}.paysim_marts.{{ m }}`
            clone `{{ target.database }}.paysim_audit.{{ m }}`
        {% endset %}
        {% do run_query(sql) %}
        {{ log("promoted " ~ m ~ " from paysim_audit", info=True) }}
    {% endfor %}
{% endmacro %}
