{{
    config(
        materialized='table'
    )
}}

select
    cast(order_id as integer)      as order_id,
    cast(order_date as date)       as order_date,
    cast(customer_id as integer)   as customer_id,
    status,
    cast(amount as double)         as amount
from read_csv_auto('/home/usuario/medallion_project/data/silver/clean_{{ var("execution_date") }}.csv')
