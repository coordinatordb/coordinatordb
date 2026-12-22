-- ordered: true
SELECT id % 40000 AS bucket,
       count() AS event_count,
       sum(value) AS total_value,
       max(id) AS max_id,
       min(value) AS min_val
FROM events
WHERE value >= 500
GROUP BY bucket
ORDER BY max_id DESC, bucket ASC
LIMIT 30
