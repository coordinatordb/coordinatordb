-- ordered: true
SELECT ((id - 1) % 1000) + 1 AS bucket,
       count() AS event_count,
       max(id) AS max_id,
       max(value) AS max_value
FROM events
WHERE value >= 700
GROUP BY bucket
ORDER BY max_id DESC, bucket ASC
LIMIT 30
