-- ordered: true
SELECT
    event_type,
    count(DISTINCT ceil(value / 100)) AS distinct_buckets,
    count(*) AS cnt
FROM events
GROUP BY event_type
ORDER BY event_type ASC
