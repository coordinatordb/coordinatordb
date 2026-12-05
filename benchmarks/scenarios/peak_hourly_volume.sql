-- ordered: true
SELECT day, max(hourly_count) AS busiest_hour_count
FROM (
    SELECT toDate(ts) AS day, toHour(ts) AS hour_of_day, count() AS hourly_count
    FROM events
    GROUP BY day, hour_of_day
) AS hourly_counts
GROUP BY day
ORDER BY day
