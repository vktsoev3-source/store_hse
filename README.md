## Модель данных

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_id"
    dim_dates ||--o{ fct_orders : "order_date"
    fct_orders ||--|{ fct_order_items : "order_id"
    dim_customers ||--o{ fct_order_items : "customer_id"
    dim_products ||--o{ fct_order_items : "product_id"
    dim_dates ||--o{ fct_order_items : "order_date"
```

| Витрина | 1 строка | Вопрос |
|---|---|---|
| fct_orders | Нетестовый заказ | Выручка по месяцам и средний чек по городам |
| fct_order_items | Товар в нетестовом заказе | Выручка по категориям|
| dim_customers | Клиент| Доля покупателей по каналам привлечения |
| dim_products | Товар | Какие товары относятся к брендам и категориям |
| dim_dates | Календарный день | Динамика продаж по месяцам и дням недели |

| Витрина | Распределение | Обоснование |
|---|---|---|
| fct_orders | distributed by (order_id) | Заказы соединяются со своими позициями по order id, поэтому обе таблицы распределены по этому полю. |
| fct_order_items | distributed by (order_id) | Заказы соединяются со своими позициями по order id, поэтому обе таблицы распределены по этому полю. |
| dim_customers | distributed replicated | Маленькие измерения: JOIN с ними идёт без пересылки строк. |
| dim_products | distributed replicated | Маленькие измерения: JOIN с ними идёт без пересылки строк. |
| dim_dates | distributed replicated | Маленькие измерения: JOIN с ними идёт без пересылки строк. |

 Lineage

![](docs/lineage.png)

Заказ 113 стоит 200 рублей, по нему зарегистрированы две успешные оплаты по 200 рублей. Всего оплачено 400.
Тест assert_confirmed_orders_not_overpaid обнаруживает переплату и выдаёт предупреждение ,которое не останавливает сборку проекта.