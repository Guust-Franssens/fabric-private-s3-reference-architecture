{# Engine differences, resolved with adapter.dispatch so every model has exactly one copy. #}

{% macro timestamp_literal(value) -%}
    {{ return(adapter.dispatch('timestamp_literal', 'inventory')(value)) }}
{%- endmacro %}

{% macro spark__timestamp_literal(value) -%}
    timestamp '{{ value }}'
{%- endmacro %}

{% macro polars__timestamp_literal(value) -%}
    cast('{{ value }}' as timestamptz)
{%- endmacro %}

{% macro default__timestamp_literal(value) -%}
    {{ exceptions.raise_compiler_error("timestamp_literal has no implementation for " ~ target.type) }}
{%- endmacro %}

{# NOT NULL guard. With var('guard') the unreachable literal makes Spark infer a NOT NULL column (v2.2 tables have
   required fields), and a real null still fails the write through raise_error. #}
{% macro required(expression, literal='0L') -%}
    {{ return(adapter.dispatch('required', 'inventory')(expression, literal)) }}
{%- endmacro %}

{% macro spark__required(expression, literal) -%}
    {%- if var('guard', false) -%}
        coalesce({{ expression }}, raise_error('Unexpected null in inventory data'), {{ literal }})
    {%- else -%}
        {{ expression }}
    {%- endif -%}
{%- endmacro %}

{% macro default__required(expression, literal) -%}
    {%- if var('guard', false) -%}
        {{ exceptions.raise_compiler_error("var guard is Spark-only; pass guard: false on " ~ target.type) }}
    {%- endif -%}
    {{ expression }}
{%- endmacro %}
