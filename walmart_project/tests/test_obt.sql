{{ config(severity='warn')}}

select 1
from 
    {{ ref('obt_b') }}as obt
where
    obt.order_id is null
    or obt.customer_id is null
    or obt.order_item_id is null
    or obt.product_id is null
    or obt.order_created_timestamp is null
    or obt.order_updated_timestamp is null