{# The only two supported adapters. Anything else fails at parse time instead of half-working. #}
{% macro inventory_engine() -%}
    {%- if target.type not in ('spark', 'polars') -%}
        {{ exceptions.raise_compiler_error("inventory supports the spark and polars adapters, not " ~ target.type) }}
    {%- endif -%}
    {{ return(target.type) }}
{%- endmacro %}

{# Spark-only model configs. Every model calls this macro, so polars nodes get no file_format, no tblproperties
   and an empty pre-hook list (a hook string from dbt_project.yml would be rendered late and still exist).
   The hook SQL is rendered at run time with the node context. #}
{% macro inventory_model_config() -%}
    {%- if inventory_engine() == 'spark' -%}
        {{ config(
            file_format='iceberg',
            tblproperties={'format-version': '2', 'commit.retry.num-retries': '0'},
            pre_hook=[
                "set `spark.sql.iceberg.snapshot-property.execution_id`=`{{ inventory_execution_id() }}`",
                "set `spark.sql.iceberg.snapshot-property.table_identifier`=`{{ this.schema }}.{{ this.identifier }}`",
            ],
        ) }}
    {%- endif -%}
{%- endmacro %}

{# Validated vars. They are interpolated into SQL, so their shapes are checked before use. #}
{% macro inventory_snapshot_date() -%}
    {%- set value = var('snapshot_date') -%}
    {%- if value is not string or not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', value) -%}
        {{ exceptions.raise_compiler_error("var snapshot_date must be an ISO date string YYYY-MM-DD") }}
    {%- endif -%}
    {{ return(value) }}
{%- endmacro %}

{% macro inventory_snapshot_id() -%}
    {{ return(inventory_snapshot_date() | replace('-', '')) }}
{%- endmacro %}

{% macro inventory_batch_id() -%}
    {{ return('inventory_' ~ inventory_snapshot_id()) }}
{%- endmacro %}

{% macro inventory_execution_id() -%}
    {%- set value = var('execution_id') -%}
    {%- if value is not string
        or not modules.re.fullmatch('[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', value) -%}
        {{ exceptions.raise_compiler_error("var execution_id must be a canonical lowercase UUID") }}
    {%- endif -%}
    {{ return(value) }}
{%- endmacro %}

{# _source_file is the OneLake URI the notebook read the file from (v2.2 semantics), never the reader's
   local copy, so both engines write the same value. #}
{% macro inventory_source_file(table_name) -%}
    {%- set root = var('raw_uri_root') -%}
    {%- if root is not string or not modules.re.match('[a-z][a-z0-9+.-]*://.', root)
        or modules.re.search("['\"?#\\s\\\\]", root) or root.endswith('/') -%}
        {{ exceptions.raise_compiler_error("var raw_uri_root must be a URI without quotes, query, fragment or trailing slash") }}
    {%- endif -%}
    {{ return(root ~ '/' ~ inventory_raw_file(table_name)) }}
{%- endmacro %}

{# The raw export file behind each source table; sources.yml derives external.location the same way. #}
{% macro inventory_raw_file(table_name) -%}
    {%- set parts = table_name.split('_') -%}
    {%- if parts | length != 2 or parts[0] != 'stock' or parts[1] not in ('001', '002') -%}
        {{ exceptions.raise_compiler_error("unknown raw stock table " ~ table_name) }}
    {%- endif -%}
    {{ return('inventory_stock_' ~ inventory_snapshot_id() ~ '_000000_' ~ parts[1] ~ '.csv') }}
{%- endmacro %}
