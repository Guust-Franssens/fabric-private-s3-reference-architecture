{{ inventory_model_config() }}
with stock as (
    select *, on_hand_units < daily_demand_units * lead_time_days + safety_stock_units as at_risk
    from {{ ref('sl_inventory') }}
)
select snapshot_date_id, snapshot_date, site_id, site_name, region_name,
       cast(count(*) as bigint) as inventory_pairs,
       {{ required('sum(on_hand_units)') }} as on_hand_units,
       {{ required('cast(sum(case when at_risk then 1 else 0 end) as bigint)') }} as at_risk_pairs,
       {{ required('sum(case when at_risk then greatest(target_stock_units - on_hand_units, 0) else 0 end)') }} as proposed_units,
       '{{ inventory_execution_id() }}' as execution_id,
       {{ timestamp_literal(modules.datetime.datetime.now(modules.pytz.utc).isoformat()) }} as written_at
from stock
group by snapshot_date_id, snapshot_date, site_id, site_name, region_name
