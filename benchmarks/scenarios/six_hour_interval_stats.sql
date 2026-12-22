-- ordered: true
SELECT toStartOfInterval(ts, INTERVAL 6 HOUR) AS bucket_6h, count() AS row_count, avg(value) AS avg_value
FROM events
GROUP BY bucket_6h
ORDER BY bucket_6h
