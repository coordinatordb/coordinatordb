-- ordered: true
SELECT bucket, count() AS row_count, sum(value) AS total_value
FROM (
    SELECT 'low' AS bucket, value FROM events WHERE value < 100000
    UNION ALL
    SELECT 'high' AS bucket, value FROM events WHERE value >= 900000
) AS buckets
GROUP BY bucket
ORDER BY bucket
