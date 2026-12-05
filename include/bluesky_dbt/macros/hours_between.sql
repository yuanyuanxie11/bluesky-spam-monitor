{#- Hours between two timestamps, with minute precision. -#}
{% macro hours_between(start_ts, end_ts) -%}
    datediff('minute', {{ start_ts }}, {{ end_ts }}) / 60.0
{%- endmacro %}
