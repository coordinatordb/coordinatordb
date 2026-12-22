-- ordered: true
SELECT toHour(ts) AS hr, user_id % 64 AS bucket, count(*) AS cnt, sum(value) AS total_value
FROM events
GROUP BY hr, bucket
ORDER BY hr ASC, bucket ASC
LIMIT 50
