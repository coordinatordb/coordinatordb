-- ordered: true
SELECT toDate(ts) AS day, user_id % 32 AS bucket, count(*) AS cnt, sum(value) AS total_value
FROM events
WHERE value >= 300
GROUP BY day, bucket
ORDER BY cnt DESC, day ASC, bucket ASC
LIMIT 50
