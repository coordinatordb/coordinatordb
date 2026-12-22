-- ordered: true
SELECT toStartOfInterval(ts, INTERVAL 10 MINUTE) AS bucket,
       uniqExact(event_type) AS unique_types,
       count() AS event_count
FROM events
WHERE value >= 800
GROUP BY bucket
ORDER BY unique_types DESC, event_count DESC, bucket ASC
LIMIT 20
