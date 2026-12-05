-- ordered: true
SELECT toStartOfInterval(ts, INTERVAL 1 MINUTE) AS minute_start, count() AS event_count
FROM events
GROUP BY minute_start
ORDER BY event_count DESC, minute_start
LIMIT 10
