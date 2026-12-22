-- ordered: true
SELECT toDate(ts) AS day, count(DISTINCT event_type) AS types, count(DISTINCT user_id) AS users
FROM events
WHERE value >= 200
GROUP BY day
ORDER BY day ASC
LIMIT 20
