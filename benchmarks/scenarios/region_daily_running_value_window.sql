-- ordered: true
WITH region_days AS (
    SELECT u.region AS region,
           toDate(e.ts) AS day,
           sum(e.value) AS daily_val
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
    GROUP BY u.region, day
)
SELECT region,
       day,
       daily_val,
       sum(daily_val) OVER (PARTITION BY region ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_val
FROM region_days
ORDER BY region, day
