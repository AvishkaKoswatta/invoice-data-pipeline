{{ config(materialized='table') }}

SELECT
    customer_id,
    firstname,
    lastname,
    phone,
    city,
    email,
    created_at,
    dbt_valid_from AS updated_at
FROM {{ ref('customers_snapshot') }}
WHERE dbt_valid_to IS NULL