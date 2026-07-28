{{ config(
    materialized='view', -- Or 'table' if preferred for staging
    description='Staging model for orders data, including PII masking.'
) }}

SELECT
    order_id,
    SHA256(customer_email) AS customer_email_masked, -- PII masking applied due to 'PII' tag
    total_amount,
    order_status,
    created_at
FROM
    {{ source('postgres', 'orders') }} -- Assumes 'postgres' is a dbt source defined in sources.yml mapping to my_company.public
