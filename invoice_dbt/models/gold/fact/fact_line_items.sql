{{ config(
    materialized='incremental',
    unique_key='line_item_id'
) }}

WITH line_items AS (
    SELECT DISTINCT *
    FROM {{ ref('silver_line_items') }}
),

products AS (
    SELECT product_id, INITCAP(product_name) AS product_name
    FROM {{ ref('dim_products') }}
    GROUP BY product_id, product_name
),

joined AS (
    SELECT
        li.line_item_id,
        li.invoice_id,
        dp.product_id,
        li.quantity,
        li.unit_price,
        li.quantity * li.unit_price AS line_total,
        li.created_at
    FROM line_items li
    LEFT JOIN products dp
        ON INITCAP(li.product_name) = dp.product_name
)

SELECT *
FROM joined

{% if is_incremental() %}
-- Only insert rows that do not exist in the target
WHERE line_item_id NOT IN (SELECT line_item_id FROM {{ this }})
{% endif %}