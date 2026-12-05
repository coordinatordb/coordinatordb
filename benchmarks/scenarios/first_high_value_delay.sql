-- ordered: true
SELECT user_id, dateDiff('second', min(ts), minIf(ts, value >= 900)) AS delay_seconds
FROM events
GROUP BY user_id
HAVING countIf(value >= 900) > 0
ORDER BY delay_seconds DESC, user_id
LIMIT 20
