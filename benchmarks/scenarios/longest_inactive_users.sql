-- ordered: true
SELECT user_id, dateDiff('day', max(toDate(ts)), toDate('2024-01-31')) AS inactive_days
FROM events
GROUP BY user_id
ORDER BY inactive_days DESC, user_id
LIMIT 20
