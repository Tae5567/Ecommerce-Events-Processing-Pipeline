-- models/staging/stg_orders.sql
-- Staging layer: type-cast, rename, light cleaning only.
-- No business logic here.

{{
  config(
    materialized   = 'incremental',
    unique_key     = 'order_id',
    partition_by   = {'field': 'order_date', 'data_type': 'date'},
    cluster_by     = ['shipping_country', 'status'],
    incremental_strategy = 'merge',
    on_schema_change = 'sync_all_columns'
  )
}}

WITH source AS (
    SELECT * FROM {{ source('raw', 'orders') }}
    {% if is_incremental() %}
    -- Only process new/updated rows
    WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
    {% endif %}
),

cleaned AS (
    SELECT
        order_id,
        user_id,
        session_id,
        UPPER(TRIM(status))                            AS status,
        items,                                         -- ARRAY of STRUCT
        ROUND(CAST(subtotal       AS NUMERIC), 2)      AS subtotal,
        ROUND(CAST(tax            AS NUMERIC), 2)      AS tax,
        ROUND(CAST(shipping_cost  AS NUMERIC), 2)      AS shipping_cost,
        ROUND(CAST(total_amount   AS NUMERIC), 2)      AS total_amount,
        UPPER(TRIM(currency))                          AS currency,
        UPPER(TRIM(shipping_country))                  AS shipping_country,
        LOWER(TRIM(payment_method))                    AS payment_method,
        PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', created_at) AS created_at,
        PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', updated_at) AS updated_at,
        DATE(PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', created_at)) AS order_date,
        -- Derived
        ARRAY_LENGTH(items)                            AS item_count,
        total_amount - tax - shipping_cost             AS net_revenue,
        -- Audit
        CURRENT_TIMESTAMP()                            AS _dbt_loaded_at
    FROM source
    WHERE
        order_id IS NOT NULL
        AND user_id IS NOT NULL
        AND total_amount > 0
        AND total_amount < 100000   -- sanity guard
)

SELECT * FROM cleaned
