-- ordered: true
WITH hourly AS (
    SELECT toDate(ts) AS day, toHour(ts) AS hr, sum(value) AS hourly_total
    FROM events
    GROUP BY day, hr
)
SELECT day, hr,
       avg(hourly_total) OVER (PARTITION BY day ORDER BY hr ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_avg_3h
FROM hourly
ORDER BY day, hr
LIMIT 200
