WITH ranked_customers AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY updated_at DESC
        ) AS rn,
        REGEXP_REPLACE(phone, '[^0-9]', '', 'g') AS phone_clean
    FROM {{ ref('bronze_customers') }}
)

SELECT
    customer_id,
    LOWER(firstname) AS firstname,
    LOWER(lastname) AS lastname,
    phone,
    LOWER(city) AS city,
    LOWER(email) AS email,
    created_at,
    updated_at,
    CASE
        WHEN firstname IS NULL
          OR lastname IS NULL
          OR phone IS NULL
          OR city IS NULL
          OR email IS NULL
          OR created_at IS NULL
          OR updated_at IS NULL
        THEN TRUE
        ELSE FALSE
    END AS has_nulls
FROM ranked_customers
WHERE rn = 1