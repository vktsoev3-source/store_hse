with source_total as (
    select
        coalesce(sum(o.total_amount), 0) as source_revenue
    from {{ source('shop', 'orders') }} as o
    where o.status = 'paid'
      and exists (
          select 1
          from {{ source('shop', 'payments') }} as p
          where p.order_id = o.order_id
            and p.payment_status = 'success'
            and p.amount >= 0
      )
),

mart_total as (
    select
        coalesce(sum(order_amount), 0) as mart_revenue
    from {{ ref('fct_orders') }}
    where is_confirmed
)

select
    s.source_revenue,
    m.mart_revenue
from source_total as s
cross join mart_total as m
where s.source_revenue is distinct from m.mart_revenue