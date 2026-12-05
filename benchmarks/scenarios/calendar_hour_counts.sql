-- ordered: true
SELECT toDate(ts) AS day, toHour(ts) AS hour_of_day, count() AS hourly_count
FROM events
GROUP BY day, hour_of_day
ORDER BY day, hour_of_day
