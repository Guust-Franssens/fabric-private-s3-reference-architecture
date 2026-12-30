{# Hardcoded counts of the supplied fixture snapshot; any other snapshot date disables this test. #}
{{ config(enabled=(var('snapshot_date') == '2026-09-01')) }}
with raw as (
    select count(*) as received from {{ ref('br_inventory_stock') }}
), audit as (
    select count(*) as rejected from {{ ref('audit_inventory_rejected') }}
), sites as (
    select count(*) as site_count, sum(inventory_pairs) as pairs,
           sum(at_risk_pairs) as at_risk, sum(proposed_units) as proposed
    from {{ ref('gd_agg_inventory_site') }}
), orders as (
    select count(*) as proposals, sum(suggested_units) as units from {{ ref('gd_fct_replenishment') }}
), silver as (
    select count(*) as silver_rows from {{ ref('sl_inventory') }}
), reasons as (
    select count(*) as quantity_rejections from {{ ref('audit_inventory_rejected') }}
    where rejection_reason = 'invalid_quantity'
)
select * from raw cross join audit cross join sites cross join orders cross join silver cross join reasons
where received <> 146 or rejected <> 1 or quantity_rejections <> 1 or received - rejected - pairs <> 1
   or silver_rows <> 144
   or site_count <> 6 or pairs <> 144 or at_risk <> proposals or proposed <> units
   or proposals <> 7 or units <> 373
