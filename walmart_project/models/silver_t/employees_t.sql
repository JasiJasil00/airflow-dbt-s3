{{
    config(
        materialized='incremental',
        unique_key='employee_id'
    )
}}

SELECT
    *,
    current_timestamp() AS processed_at
FROM {{ source('walmart_databricks', 'employees') }}


{% if is_incremental() %}
    where updated_timestamp > (
        SELECT COALESCE(
            MAX(updated_timestamp),
            TIMESTAMP '1900-01-01 00:00:00'
        )
        FROM {{ this }}
    )
{% endif %}