{{ inventory_model_config() }}
with classified as (
    select *, {{ rejection_reason() }} as rejection_reason
    from {{ ref('br_inventory_stock') }}
)
select * from classified where rejection_reason <> ''
