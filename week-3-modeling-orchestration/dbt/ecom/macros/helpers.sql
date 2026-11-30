{% macro to_usd(amount, currency_rate) -%}
  cast({{ amount }} / {{ currency_rate }} as decimal(18, 2))
{%- endmacro %}

{% macro end_of_time() -%}
  cast(timestamp '9999-12-31 00:00:00 UTC' as timestamp(6) with time zone)
{%- endmacro %}

{% macro beginning_of_time() -%}
  cast(timestamp '1900-01-01 00:00:00 UTC' as timestamp(6) with time zone)
{%- endmacro %}

{% macro table_properties(partitioning=none) -%}
  {%- if target.type == 'trino' and partitioning -%}
    {{ return({"partitioning": "ARRAY[" ~ partitioning ~ "]"}) }}
  {%- else -%}
    {{ return({}) }}
  {%- endif -%}
{%- endmacro %}

{% test recency_within(model, column_name, hours) %}
  select max({{ column_name }}) as latest
  from {{ model }}
  having max({{ column_name }}) < current_timestamp - interval '{{ hours }}' hour
{% endtest %}
