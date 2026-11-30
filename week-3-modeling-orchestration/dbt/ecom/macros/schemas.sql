{% macro lake_schema(layer) -%}
  {%- if target.type == 'athena' -%}ecom_dp_{{ layer }}{%- else -%}{{ layer }}{%- endif -%}
{%- endmacro %}

{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}
    {{ target.schema }}
  {%- else -%}
    {{ lake_schema(custom_schema_name | trim) }}
  {%- endif -%}
{%- endmacro %}
