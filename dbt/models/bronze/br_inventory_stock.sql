{{ inventory_model_config() }}
with exports as (
    {% for table_name in ['stock_001', 'stock_002'] %}
    {{ 'union all' if not loop.first }}
    select *, '{{ inventory_source_file(table_name) }}' as _source_file from {{ source('stock', table_name) }}
    {% endfor %}
)
select
       {% if var('guard', false) %}
       {% for field in var('raw_fields') %}
       {{ required(field, "''") }} as {{ field }},
       {% endfor %}
       {{ required('_source_file', "''") }} as _source_file,
       {% else %}
       *,
       {% endif %}
       'inventory' as _source_system,
       {{ timestamp_literal(run_started_at.isoformat()) }} as _load_ts,
       '{{ inventory_execution_id() }}' as _execution_id,
       '{{ inventory_batch_id() }}' as _batch_id
from exports
