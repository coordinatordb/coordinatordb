-- ordered: true
SELECT user_id, uniqExact(toDayOfWeek(ts)) AS active_weekdays
FROM events
WHERE value >= 800
GROUP BY user_id
ORDER BY user_id
LIMIT 100
