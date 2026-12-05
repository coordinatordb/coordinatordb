-- ordered: true
SELECT toHour(ts) AS hour_of_day, count() AS row_count, avg(value) AS average_value
FROM events
GROUP BY hour_of_day
ORDER BY hour_of_day
