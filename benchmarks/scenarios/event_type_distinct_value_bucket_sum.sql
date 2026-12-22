-- ordered: true
SELECT event_type,
       sum(DISTINCT toUInt16(floor(value))) AS distinct_bucket_sum,
       count(DISTINCT toUInt16(floor(value))) AS distinct_buckets
FROM events
WHERE value >= 200
GROUP BY event_type
ORDER BY event_type
