-- tests/assert_no_revenue_gaps.sql
-- Detects missing days in the revenue fact table (data freshness / load failure).

WITH date_spine AS (
    SELECT date
    FROM UNNEST(GENERATE_DATE_ARRAY(
        DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY),
        DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    )) AS date
),

loaded_dates AS (
    SELECT DISTINCT order_date FROM {{ ref('fct_daily_revenue') }}
    WHERE order_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
)

SELECT
    d.date AS missing_date
FROM date_spine d
LEFT JOIN loaded_dates l ON d.date = l.order_date
WHERE l.order_date IS NULL
