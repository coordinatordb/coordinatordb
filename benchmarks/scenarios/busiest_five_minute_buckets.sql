-- ordered: true
SELECT toStartOfInterval(ts, INTERVAL 5 MINUTE) AS bucket,
       count() AS event_count,
       avg(value) AS avg_value
FROM events
GROUP BY bucket
ORDER BY event_count DESC, bucket ASC
LIMIT 20
