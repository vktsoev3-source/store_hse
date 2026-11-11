with recursive category_tree as (
    select
        c.category_id,
        c.parent_category_id,
        c.category_name,
        null::text as parent_category_name,
        c.category_name as root_category_name
    from {{ ref('stg_shop__product_categories') }} as c
    where c.parent_category_id is null

    union all

    select
        c.category_id,
        c.parent_category_id,
        c.category_name,
        t.category_name as parent_category_name,
        t.root_category_name
    from {{ ref('stg_shop__product_categories') }} as c
    join category_tree as t
        on c.parent_category_id = t.category_id
)

select
    p.product_id,
    p.product_name,
    p.brand,
    t.category_name,
    t.parent_category_name,
    t.root_category_name
from {{ ref('stg_shop__products') }} as p
left join category_tree as t
    on t.category_name = p.category