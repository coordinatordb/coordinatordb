-- ordered: true
WITH early AS (
    SELECT u.region AS region, sum(e.value) AS early_total
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
    WHERE e.ts < toDateTime('2024-01-15 00:00:00')
    GROUP BY u.region
),
late AS (
    SELECT u.region AS region, sum(e.value) AS late_total
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
    WHERE e.ts >= toDateTime('2024-01-15 00:00:00')
    GROUP BY u.region
)
SELECT early.region AS region, early.early_total, late.late_total, late.late_total - early.early_total AS growth
FROM early
INNER JOIN late ON early.region = late.region
ORDER BY region
