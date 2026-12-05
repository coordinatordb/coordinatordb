-- ordered: true
SELECT toUInt64(floor(value / 25)) AS value_bucket, count() AS row_count
FROM events
GROUP BY value_bucket
ORDER BY value_bucket
