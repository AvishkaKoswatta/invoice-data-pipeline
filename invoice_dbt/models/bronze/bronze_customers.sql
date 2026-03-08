{{ config(materialized = 'incremental', unique_key='customer_id')}}

SELECT * FROM {{ source('raw', 'customers') }}

{% if is_incremental() %}
    WHERE updated_at > (SELECT COALESCE(MAX(updated_at), '1990-01-01') FROM  {{this}})
{% endif %}