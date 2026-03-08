WITH payment_summary AS (
    SELECT
        invoice_id,
        SUM(amount_paid) AS total_paid,
        COUNT(payment_id) AS payment_count,
        MAX(payment_date) AS last_payment_date
    FROM {{ ref('silver_payments') }}
    GROUP BY invoice_id
)

SELECT
    i.invoice_id,
    i.customer_id,
    i.invoice_number,
    i.invoice_date,
    i.due_date,

    -- measures
    i.total_amount,
    COALESCE(p.total_paid,0) AS total_paid,
    COALESCE(p.payment_count,0) AS payment_count,
    (i.total_amount - COALESCE(p.total_paid,0)) AS balance_due,

    -- useful metrics

    DATEDIFF('day', i.invoice_date, i.due_date) AS invoice_term_days,
    DATEDIFF('day', i.invoice_date, p.last_payment_date) AS days_to_payment,

    -- dimensions
    i.status,

    i.created_at,
    i.updated_at

FROM {{ ref('silver_invoices') }} i
LEFT JOIN payment_summary p
    ON i.invoice_id = p.invoice_id