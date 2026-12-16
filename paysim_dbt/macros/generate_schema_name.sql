{#- Live: use the +schema name as-is (Terraform-managed datasets).
    Audit: put every model in the shadow dataset, for blue-green comparison. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name in ['audit', 'sa_audit', 'ci'] or custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}