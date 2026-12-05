-- ordered: true
SELECT day, event_count - lag(event_count, 1, toInt64(0)) OVER (ORDER BY day) AS count_change
FROM (
    SELECT toDate(ts) AS day, toInt64(count()) AS event_count
    FROM events
    GROUP BY day
) AS daily_counts
ORDER BY day
