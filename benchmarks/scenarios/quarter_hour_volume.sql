-- ordered: true
SELECT toStartOfInterval(ts, INTERVAL 15 MINUTE) AS bucket_start,
       count() AS event_count, sum(value) AS total_value
FROM events
GROUP BY bucket_start
ORDER BY bucket_start
