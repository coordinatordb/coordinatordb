-- ordered: true
SELECT toDate(ts) AS day, uniqExact(user_id) AS active_users
FROM events
GROUP BY day
ORDER BY day
