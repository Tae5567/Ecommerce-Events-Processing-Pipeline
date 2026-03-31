-- models/staging/stg_payments.sql
{{
  config(
    materialized         = 'incremental',
    unique_key           = 'payment_id',
    partition_by         = {'field': 'payment_date', 'data_type': 'date'},
    incremental_strategy = 'merge'
  )
}}

WITH source AS (
    SELECT * FROM {{ source('raw', 'payments') }}
    {% if is_incremental() %}
    WHERE DATE(processed_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
    {% endif %}
)

SELECT
    payment_id,
    order_id,
    user_id,
    ROUND(CAST(amount AS NUMERIC), 2)                  AS amount,
    UPPER(TRIM(currency))                              AS currency,
    UPPER(TRIM(status))                                AS status,
    LOWER(TRIM(payment_method))                        AS payment_method,
    LOWER(TRIM(gateway))                               AS gateway,
    gateway_txn_id,
    failure_reason,
    PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', processed_at) AS processed_at,
    DATE(PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', processed_at)) AS payment_date,
    status = 'COMPLETED'                               AS is_successful,
    CURRENT_TIMESTAMP()                                AS _dbt_loaded_at
FROM source
WHERE payment_id IS NOT NULL
  AND order_id   IS NOT NULL
  AND amount > 0
