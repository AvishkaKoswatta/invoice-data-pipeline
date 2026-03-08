{{ config(
    materialized='incremental',
    unique_key='payment_id'
) }}

SELECT
    p.payment_id,
    p.invoice_id,           -- FK to dim_invoice or fact_invoice
    p.amount_paid,
    p.payment_date,
    p.method,               -- could link to dim_payment_method if you want
    p.created_at,
    p.updated_at
FROM {{ ref('silver_payments') }} p