-- ordered: true
SELECT user_id, min(toDate(ts)) AS first_day, max(toDate(ts)) AS last_day
FROM events
GROUP BY user_id
ORDER BY user_id
