-- ordered: true
WITH daily AS (
    SELECT toDate(ts) AS day, sum(value) AS daily_total
    FROM events
    GROUP BY day
)
SELECT day,
       daily_total,
       sum(daily_total) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total
FROM daily
ORDER BY day
