{{ config(materialized = 'incremental', unique_key='payment_id')}}

SELECT * FROM {{ source('raw', 'payments') }}

{% if is_incremental() %}
    WHERE updated_at > (SELECT COALESCE(MAX(updated_at), '1990-01-01') FROM  {{this}})
{% endif %}