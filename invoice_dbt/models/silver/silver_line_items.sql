WITH ranked_items AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY line_item_id
               ORDER BY created_at DESC
           ) AS rn
    FROM {{ ref('bronze_line_items') }}
)

SELECT
    line_item_id,
    invoice_id,
    INITCAP(product_name) AS product_name, -- normalize text
    CASE 
        WHEN quantity <= 0 THEN NULL
        ELSE quantity
    END AS quantity,
    CASE
        WHEN unit_price < 0 THEN NULL 
        ELSE unit_price
    END AS unit_price,
    quantity * unit_price AS line_total, -- recalc derived column
    created_at,
    {{ is_null(['invoice_id','product_name','quantity','unit_price','created_at']) }} AS has_nulls
FROM ranked_items
WHERE rn = 1