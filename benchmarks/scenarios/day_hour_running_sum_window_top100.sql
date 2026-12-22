-- ordered: true
WITH hourly AS (
    SELECT toDate(ts) AS day, toHour(ts) AS hr, count() AS cnt, sum(value) AS hourly_total
    FROM events
    GROUP BY day, hr
)
SELECT day, hr, cnt,
       sum(hourly_total) OVER (PARTITION BY day ORDER BY hr ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS day_cum_value
FROM hourly
ORDER BY day ASC, hr ASC
LIMIT 100
