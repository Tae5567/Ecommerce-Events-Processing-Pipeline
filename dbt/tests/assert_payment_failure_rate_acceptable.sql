-- tests/assert_payment_failure_rate_acceptable.sql
-- Fails if daily payment failure rate exceeds 15% on any single day
-- dbt test will catch this before the mart is refreshed

SELECT
    payment_date,
    COUNTIF(status = 'FAILED')                       AS failed_count,
    COUNT(*)                                         AS total_count,
    ROUND(COUNTIF(status='FAILED') / COUNT(*) * 100, 2) AS failure_rate_pct
FROM {{ ref('stg_payments') }}
WHERE payment_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY payment_date
HAVING failure_rate_pct > 15
