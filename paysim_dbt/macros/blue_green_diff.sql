{#- Rows present on only one side. Zero rows returned = shadow and live are identical. -#}
{% macro blue_green_diff(live_dataset, model_name) %}
    {%- set live = '`' ~ target.database ~ '.' ~ live_dataset ~ '.' ~ model_name ~ '`' -%}
    {%- set shadow = '`' ~ target.database ~ '.paysim_audit.' ~ model_name ~ '`' -%}
    select 'only_in_live' as side, * from (select * from {{ live }} except distinct select * from {{ shadow }})
    union all
    select 'only_in_shadow' as side, * from (select * from {{ shadow }} except distinct select * from {{ live }})
{% endmacro %}
