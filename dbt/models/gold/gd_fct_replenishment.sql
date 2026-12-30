{{ inventory_model_config() }}
select snapshot_date_id, snapshot_date, site_id, product_id, on_hand_units,
       daily_demand_units * lead_time_days + safety_stock_units as reorder_point_units,
       target_stock_units, greatest(target_stock_units - on_hand_units, 0) as suggested_units,
       '{{ inventory_execution_id() }}' as execution_id,
       {{ timestamp_literal(modules.datetime.datetime.now(modules.pytz.utc).isoformat()) }} as written_at
from {{ ref('sl_inventory') }}
where on_hand_units < daily_demand_units * lead_time_days + safety_stock_units
