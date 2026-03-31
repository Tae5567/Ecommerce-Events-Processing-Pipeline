-- models/marts/fct_daily_revenue.sql
-- Fact table: daily revenue by country, category, payment method
{{
  config(
    materialized = 'table',
    partition_by = {'field': 'order_date', 'data_type': 'date'},
    cluster_by   = ['shipping_country', 'category']
  )
}}

SELECT
    order_date,
    shipping_country,
    category,
    payment_method,

    COUNT(DISTINCT order_id)                 AS total_orders,
    COUNT(DISTINCT user_id)                  AS unique_customers,
    SUM(quantity)                            AS units_sold,
    ROUND(SUM(line_revenue), 2)              AS gross_revenue,
    ROUND(SUM(CASE WHEN payment_successful THEN line_revenue ELSE 0 END), 2)
                                             AS collected_revenue,
    ROUND(AVG(unit_price), 2)               AS avg_unit_price,
    ROUND(AVG(discount_pct) * 100, 1)       AS avg_discount_pct,
    COUNTIF(NOT payment_successful)          AS failed_payment_orders,
    ROUND(
        SAFE_DIVIDE(
            COUNTIF(NOT payment_successful),
            COUNT(DISTINCT order_id)
        ) * 100, 2
    )                                        AS payment_failure_rate_pct,
    MAX(_dbt_loaded_at)                      AS _last_refreshed_at

FROM {{ ref('int_order_items') }}
WHERE order_status NOT IN ('CANCELLED')
GROUP BY 1, 2, 3, 4
