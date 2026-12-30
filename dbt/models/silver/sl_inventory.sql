{{ inventory_model_config() }}
select distinct
    {{ required('cast(trim(snapshot_date_id) as bigint)') }} as snapshot_date_id,
    {{ required('cast(trim(snapshot_date) as date)', "date '1970-01-01'") }} as snapshot_date,
    {% for field in ['site_id', 'product_id', 'on_hand_units', 'daily_demand_units', 'lead_time_days', 'safety_stock_units', 'target_stock_units'] %}
    {{ required('cast(trim(' ~ field ~ ') as bigint)') }} as {{ field }},
    {% endfor %}
    trim(site_name) as site_name,
    trim(region_name) as region_name,
    trim(sku_code) as sku_code,
    trim(product_name) as product_name,
    trim(family_name) as family_name,
    trim(unit_name) as unit_name
from {{ ref('br_inventory_stock') }}
where {{ rejection_reason() }} = ''
