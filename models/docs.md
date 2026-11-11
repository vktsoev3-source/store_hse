{% docs __overview__ %}
Аналитические витрины интернет-магазина в Greenplum, построенные dbt.
{% enddocs %}
{% docs confirmed_order %}
Подтверждённая покупка - это заказ со статусом paid, для которого есть хотя бы одна платёжная операция с payment_status = success и неотрицательным amount.
{% enddocs %}