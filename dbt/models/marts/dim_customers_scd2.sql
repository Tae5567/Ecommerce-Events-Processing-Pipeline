-- models/marts/dim_customers_scd2.sql
-- SCD Type 2: tracks historical changes to customer attributes.
-- Uses dbt snapshots concept expressed as a mart for BigQuery.
{{
  config(
    materialized = 'incremental',
    unique_key   = 'customer_key',
    partition_by = {'field': 'valid_from', 'data_type': 'timestamp'}
  )
}}

{% set scd_cols = ['shipping_country', 'preferred_payment_method', 'customer_tier'] %}

WITH customer_current AS (
    -- Derive customer profile from latest order behaviour
    SELECT
        user_id,
        shipping_country,
        payment_method                               AS preferred_payment_method,
        CASE
            WHEN SUM(total_amount) > 5000 THEN 'platinum'
            WHEN SUM(total_amount) > 1000 THEN 'gold'
            WHEN SUM(total_amount) > 200  THEN 'silver'
            ELSE 'bronze'
        END                                          AS customer_tier,
        MIN(created_at)                              AS first_order_at,
        MAX(created_at)                              AS last_order_at,
        COUNT(DISTINCT order_id)                     AS lifetime_orders,
        ROUND(SUM(total_amount), 2)                  AS lifetime_revenue
    FROM {{ ref('stg_orders') }}
    WHERE status NOT IN ('CANCELLED')
    GROUP BY user_id, shipping_country, payment_method
),

{% if is_incremental() %}
existing AS (
    SELECT * FROM {{ this }}
    WHERE is_current = TRUE
),

changed AS (
    SELECT
        c.user_id,
        c.shipping_country,
        c.preferred_payment_method,
        c.customer_tier,
        c.first_order_at,
        c.last_order_at,
        c.lifetime_orders,
        c.lifetime_revenue
    FROM customer_current c
    LEFT JOIN existing e ON c.user_id = e.user_id
    WHERE
        e.user_id IS NULL   -- net new customer
        OR c.shipping_country        != e.shipping_country
        OR c.preferred_payment_method!= e.preferred_payment_method
        OR c.customer_tier           != e.customer_tier
),
{% endif %}

final AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['user_id', 'shipping_country',
             'preferred_payment_method', 'customer_tier']) }}
                                                     AS customer_key,
        user_id,
        shipping_country,
        preferred_payment_method,
        customer_tier,
        first_order_at,
        last_order_at,
        lifetime_orders,
        lifetime_revenue,
        CURRENT_TIMESTAMP()                          AS valid_from,
        CAST('9999-12-31' AS TIMESTAMP)              AS valid_to,
        TRUE                                         AS is_current
    FROM
        {% if is_incremental() %}
            changed
        {% else %}
            customer_current
        {% endif %}
)

SELECT * FROM final
