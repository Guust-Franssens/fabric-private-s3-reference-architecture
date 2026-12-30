{# Date-independent: each (site_id, product_id) pair appears at most once in Silver, and the Silver pairs are
   exactly the pairs of the accepted Bronze rows (Bronze rows minus the rejected rows the audit table holds). #}
with accepted as (
    select distinct cast(trim(site_id) as bigint) as site_id, cast(trim(product_id) as bigint) as product_id
    from {{ ref('br_inventory_stock') }}
    where {{ rejection_reason() }} = ''
), silver as (
    select site_id, product_id, count(*) as copies
    from {{ ref('sl_inventory') }}
    group by site_id, product_id
), received as (
    select count(*) as received from {{ ref('br_inventory_stock') }}
), rejected as (
    select count(*) as rejected from {{ ref('audit_inventory_rejected') }}
), accepted_rows as (
    select count(*) as accepted_rows from {{ ref('br_inventory_stock') }} where {{ rejection_reason() }} = ''
), rows_seen as (
    select * from received cross join rejected cross join accepted_rows
)
select 'duplicate_pair' as failure, site_id, product_id from silver where copies > 1
union all
select 'missing_in_silver' as failure, a.site_id, a.product_id
from accepted a left join silver s on a.site_id = s.site_id and a.product_id = s.product_id
where s.site_id is null
union all
select 'not_accepted_in_bronze' as failure, s.site_id, s.product_id
from silver s left join accepted a on a.site_id = s.site_id and a.product_id = s.product_id
where a.site_id is null
union all
select 'unreconciled_rows' as failure, cast(null as bigint) as site_id, cast(null as bigint) as product_id
from rows_seen where received - rejected <> accepted_rows
