{# Both engines write to the same bronze/silver/gold namespaces: no target-schema prefix. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ return(custom_schema_name | trim if custom_schema_name is not none else target.schema) }}
{%- endmacro %}

{# Models get a _polars suffix on dbt-polars so both engines can share the namespaces. Tests, sources and
   every other node type keep their names. #}
{% macro generate_alias_name(custom_alias_name=none, node=none) -%}
    {%- set base = custom_alias_name | trim if custom_alias_name is not none else node.name -%}
    {%- if node.resource_type == 'model' and inventory_engine() == 'polars' -%}
        {{ return(base ~ '_polars') }}
    {%- endif -%}
    {{ return(base) }}
{%- endmacro %}
