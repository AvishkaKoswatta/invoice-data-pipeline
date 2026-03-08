{{ config(
    materialized='incremental',
    unique_key='product_name'
) }}

WITH new_products AS (
    SELECT DISTINCT
        INITCAP(product_name) AS product_name,
        unit_price
    FROM {{ ref('silver_line_items') }}
    WHERE product_name IS NOT NULL
)

{% if is_incremental() %}
, existing_products AS (
    SELECT product_name, product_id
    FROM {{ this }}
)
, products_to_insert AS (
    SELECT np.*
    FROM new_products np
    LEFT JOIN existing_products ep
      ON np.product_name = ep.product_name
    WHERE ep.product_name IS NULL
)
{% else %}
, products_to_insert AS (
    SELECT * FROM new_products
)
{% endif %}

SELECT
    ROW_NUMBER() OVER (ORDER BY product_name)
        + COALESCE(
            {% if is_incremental() %}
                (SELECT MAX(product_id) FROM {{ this }})
            {% else %}
                0
            {% endif %},0
          ) AS product_id,
    product_name,
    unit_price,
    CURRENT_TIMESTAMP AS created_at,
    CURRENT_TIMESTAMP AS updated_at
FROM products_to_insert