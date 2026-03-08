WITH ranked_payments AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY payment_id
               ORDER BY updated_at DESC
           ) AS rn
    FROM {{ ref('bronze_payments') }}
)

SELECT
    payment_id,
    invoice_id,
    CASE
        WHEN amount_paid <= 0 THEN NULL
        ELSE amount_paid
    END AS amount_paid,
    payment_date,
    LOWER(method) AS method,
    created_at,
    updated_at,
{{ is_null(['invoice_id','amount_paid','payment_date','method','created_at','updated_at']) }} AS has_nulls
FROM ranked_payments
WHERE rn = 1