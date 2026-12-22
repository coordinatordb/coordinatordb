-- ordered: true
WITH daily AS (
    SELECT toDate(ts) AS day,
           event_type,
           sum(value) AS daily_val
    FROM events
    GROUP BY day, event_type
)
SELECT day,
       event_type,
       daily_val,
       daily_val - lag(daily_val, 1, 0.0) OVER (PARTITION BY event_type ORDER BY day) AS day_delta
FROM daily
ORDER BY event_type, day
