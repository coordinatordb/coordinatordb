-- ordered: true
SELECT toStartOfInterval(ts, INTERVAL 10 SECOND) AS bucket,
       count() AS event_count,
       sum(value) AS total_value
FROM events
WHERE ts < toDateTime('2024-01-02 00:00:00')
GROUP BY bucket
ORDER BY event_count DESC, bucket ASC
LIMIT 20
