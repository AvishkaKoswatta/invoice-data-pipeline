WITH ranked_invoices AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY invoice_id
               ORDER BY updated_at DESC
           ) AS rn
    FROM {{ ref('bronze_invoices') }}
)

SELECT
    invoice_id,
    customer_id,
    UPPER(invoice_number) AS invoice_number,
    invoice_date,
    due_date,
    CASE 
        WHEN total_amount < 0 OR total_amount > 10000000 THEN NULL
        ELSE total_amount
    END AS total_amount,
    LOWER(status) AS status,
    created_at,
    updated_at,
    -- row-level null indicator
    {{ is_null(['customer_id','invoice_number','invoice_date','due_date','total_amount','status','created_at','updated_at']) }} AS has_nulls
FROM ranked_invoices
WHERE rn = 1