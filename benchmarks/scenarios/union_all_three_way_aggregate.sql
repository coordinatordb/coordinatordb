-- ordered: true
SELECT bucket, count() AS row_count, sum(value) AS total_value, avg(value) AS avg_value
FROM (
    SELECT 'low' AS bucket, value FROM events WHERE value < 100
    UNION ALL
    SELECT 'mid' AS bucket, value FROM events WHERE value >= 450 AND value < 550
    UNION ALL
    SELECT 'high' AS bucket, value FROM events WHERE value >= 900
) AS buckets
GROUP BY bucket
ORDER BY bucket
