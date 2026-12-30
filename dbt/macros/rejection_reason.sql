{% macro rejection_reason() %}
case
    when site_id is null or not regexp_like(trim(site_id), '^[0-9]{1,10}$')
      or try_cast(trim(site_id) as bigint) not between 1 and 6
      or product_id is null or not regexp_like(trim(product_id), '^[0-9]{1,10}$')
      or try_cast(trim(product_id) as bigint) not between 1 and 24 then 'invalid_key'
    when snapshot_date is null or trim(snapshot_date) <> '{{ inventory_snapshot_date() }}'
      or snapshot_date_id is null or trim(snapshot_date_id) <> '{{ inventory_snapshot_id() }}' then 'invalid_snapshot'
    when
    {% for label in ['site_name', 'region_name', 'sku_code', 'product_name', 'family_name', 'unit_name'] %}
        {{ 'or' if not loop.first }} coalesce(trim({{ label }}), '') = ''
    {% endfor %}
        then 'missing_label'
    when
    {% for qty in ['on_hand_units', 'daily_demand_units', 'lead_time_days', 'safety_stock_units', 'target_stock_units'] %}
        {{ 'or' if not loop.first }} {{ qty }} is null
        or not regexp_like(trim({{ qty }}), '^[0-9]{1,10}$')
        or try_cast(trim({{ qty }}) as bigint) > 1000000000
    {% endfor %}
        then 'invalid_quantity'
    else ''
end
{% endmacro %}
