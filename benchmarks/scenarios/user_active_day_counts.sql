-- ordered: true
SELECT user_id, uniqExact(toDate(ts)) AS active_days
FROM events
GROUP BY user_id
ORDER BY user_id
