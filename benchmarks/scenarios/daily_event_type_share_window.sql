-- ordered: true
WITH daily_types AS (
    SELECT toDate(ts) AS day, event_type, count() AS cnt
    FROM events
    GROUP BY day, event_type
)
SELECT day,
       event_type,
       cnt,
       cnt * 1.0 / sum(cnt) OVER (PARTITION BY day) AS day_share
FROM daily_types
ORDER BY day, event_type
