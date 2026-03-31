-- models/intermediate/int_order_items.sql
-- Flatten the nested items array and join with payment status.
{{
  config(
    materialized = 'incremental',
    unique_key   = ['order_id', 'product_id'],
    partition_by = {'field': 'order_date', 'data_type': 'date'},
    cluster_by   = ['category', 'shipping_country']
  )
}}

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
    {% if is_incremental() %}
    WHERE order_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
    {% endif %}
),

payments AS (
    SELECT
        order_id,
        MAX(CASE WHEN status = 'COMPLETED' THEN amount END) AS paid_amount,
        MAX(CASE WHEN status = 'COMPLETED' THEN gateway END) AS gateway,
        COUNTIF(status = 'FAILED')                          AS failed_attempts,
        MAX(processed_at)                                   AS last_payment_at,
        LOGICAL_OR(status = 'COMPLETED')                    AS payment_successful
    FROM {{ ref('stg_payments') }}
    GROUP BY order_id
),

exploded AS (
    SELECT
        o.order_id,
        o.user_id,
        o.session_id,
        o.order_date,
        o.status           AS order_status,
        o.shipping_country,
        o.currency,
        o.payment_method,

        -- Flattened item fields
        item.product_id,
        item.product_name,
        item.category,
        item.quantity,
        item.unit_price,
        item.discount_pct,
        ROUND(item.unit_price * item.quantity * (1 - item.discount_pct), 2) AS line_revenue,

        -- Payment enrichment
        p.payment_successful,
        p.paid_amount,
        p.gateway,
        p.failed_attempts,
        p.last_payment_at,

        o.created_at,
        o._dbt_loaded_at
    FROM orders o,
         UNNEST(o.items) AS item
    LEFT JOIN payments p USING (order_id)
)

SELECT * FROM exploded
