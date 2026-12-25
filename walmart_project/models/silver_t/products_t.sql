{{
    config(
        materialized='incremental',
        unique_key='product_id'
    )
}}

SELECT
    *,
    current_timestamp() AS processed_at
FROM {{ source('walmart_databricks', 'products') }}


{% if is_incremental() %}
    where updated_timestamp > (
        SELECT COALESCE(
            MAX(updated_timestamp),
            TIMESTAMP '1900-01-01 00:00:00'
        )
        FROM {{ this }}
    )
{% endif %}