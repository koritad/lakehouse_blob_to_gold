{#
  dbt's default behaviour is to APPEND a model's custom schema to the target
  schema: target `silver` + config `schema='silver'` yields `silver_silver`.

  This override uses the custom schema verbatim instead, so models land in
  exactly the schema named in their config -- silver -> <catalog>.silver,
  gold -> <catalog>.gold. Models with no custom schema fall back to the
  target schema.

  This is the standard dbt-recommended override, documented under
  "Custom schemas / advanced custom schema configuration".
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
