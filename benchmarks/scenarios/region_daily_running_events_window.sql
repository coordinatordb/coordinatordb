-- ordered: true
WITH region_days AS (
    SELECT u.region AS region,
           toDate(e.ts) AS day,
           count() AS cnt
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
    GROUP BY u.region, day
)
SELECT region,
       day,
       cnt,
       sum(cnt) OVER (PARTITION BY region ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_cnt
FROM region_days
ORDER BY region, day
