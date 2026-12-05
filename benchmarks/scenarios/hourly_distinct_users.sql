-- ordered: true
SELECT toHour(ts) AS hour_of_day, uniqExact(user_id) AS user_count
FROM events
GROUP BY hour_of_day
ORDER BY hour_of_day
