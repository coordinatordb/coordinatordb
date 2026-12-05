-- ordered: true
SELECT toDate(ts) AS day, sum(DISTINCT toUInt16(floor(value))) AS distinct_bucket_sum
FROM events
GROUP BY day
ORDER BY day
