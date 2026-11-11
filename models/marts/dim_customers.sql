{{ config(distributed_replicated=true) }}

with confirmed_orders as (
    select
        order_id,
        customer_id,
        first_paid_at,
        order_amount
    from {{ ref('int_orders_with_payments') }}
    where is_confirmed
      and not is_test_order
),

ranked_orders as (
    select
        order_id,
        customer_id,
        first_paid_at,
        row_number() over (
            partition by customer_id
            order by first_paid_at, order_id
        ) as purchase_number,
        count(*) over (
            partition by customer_id
        ) as confirmed_orders_count,
        sum(order_amount) over (
            partition by customer_id
        ) as confirmed_revenue
    from confirmed_orders
)

select
    c.customer_id,
    c.registered_at,
    c.registration_date,
    c.city,
    c.acquisition_channel,
    o.order_id as first_confirmed_order_id,
    o.first_paid_at as first_confirmed_at,
    coalesce(o.confirmed_orders_count, 0) as confirmed_orders_count,
    coalesce(o.confirmed_revenue, 0) as confirmed_revenue,
    (o.order_id is not null) as is_buyer
from {{ ref('stg_shop__customers') }} as c
left join ranked_orders as o
    on o.customer_id = c.customer_id
   and o.purchase_number = 1