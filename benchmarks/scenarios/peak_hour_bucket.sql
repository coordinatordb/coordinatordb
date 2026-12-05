-- ordered: true
SELECT toDate(hour_start) AS day, max(hourly_count) AS busiest_hour_count
FROM (
    SELECT toStartOfInterval(ts, INTERVAL 1 HOUR) AS hour_start, count() AS hourly_count
    FROM events
    GROUP BY hour_start
) AS hourly_counts
GROUP BY day
ORDER BY day
