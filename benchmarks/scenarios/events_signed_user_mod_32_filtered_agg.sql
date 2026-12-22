-- ordered: true
SELECT ((user_id - 1) % 32) + 1 AS bucket,
       count() AS event_count,
       sum(value) AS total_value,
       avg(value) AS avg_value
FROM events
WHERE value >= 500
GROUP BY bucket
ORDER BY bucket
