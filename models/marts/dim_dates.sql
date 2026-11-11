{{ config(distributed_replicated=true) }}

{% set start_date_sql %}
    select min(order_date)
    from {{ ref('stg_shop__orders') }}
{% endset %}

{% set end_date_sql %}
    select max(order_date) + interval '1 day'
    from {{ ref('stg_shop__orders') }}
{% endset %}

with dates as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="(" ~ start_date_sql ~ ")",
        end_date="(" ~ end_date_sql ~ ")"
    ) }}
)

select
    date_day::date as order_date,
    extract(year from date_day)::integer as year,
    extract(quarter from date_day)::integer as quarter,
    extract(month from date_day)::integer as month,
    extract(isodow from date_day)::integer as day_of_week,
    extract(isodow from date_day) in (6, 7) as is_weekend
from dates