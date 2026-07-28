{{ config(
    materialized='view'
) }}

SELECT
    order_id,
    SHA256(customer_email) AS customer_email_masked, -- Apply SHA-256 masking for PII
    total_amount,
    order_status,
    created_at
FROM {{ source('postgres', 'orders') }}
