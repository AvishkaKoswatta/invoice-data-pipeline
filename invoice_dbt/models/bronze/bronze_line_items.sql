{{ config(materialized = 'incremental', unique_key='line_item_id')}}

SELECT * FROM {{ source('raw', 'line_items') }}

{% if is_incremental() %}
    WHERE created_at > (SELECT COALESCE(MAX(created_at), '1990-01-01') FROM  {{this}})
{% endif %}