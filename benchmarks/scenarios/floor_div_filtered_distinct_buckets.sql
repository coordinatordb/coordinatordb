-- ordered: true
SELECT
    count(DISTINCT floor(value / 25)) AS distinct_buckets
FROM events
WHERE value >= 100
