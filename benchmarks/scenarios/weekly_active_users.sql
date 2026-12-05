-- ordered: true
SELECT toStartOfWeek(ts, 1) AS week_start, uniqExact(user_id) AS active_users
FROM events
GROUP BY week_start
ORDER BY week_start
