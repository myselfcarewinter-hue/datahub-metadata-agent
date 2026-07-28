SELECT
    order_id,
    SHA256(customer_email) AS customer_email_masked, -- PII masking applied as per governance rule
    total_amount,
    order_status,
    created_at
FROM
    {{ source('postgres', 'orders') }}
