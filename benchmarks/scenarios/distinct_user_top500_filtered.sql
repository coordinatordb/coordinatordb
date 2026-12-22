-- ordered: true
SELECT DISTINCT user_id
FROM events
WHERE value >= 600
ORDER BY user_id
LIMIT 500
