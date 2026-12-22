-- ordered: true
SELECT
    floor(value / 50) AS bucket,
    count(*) AS cnt,
    avg(value) AS avg_val
FROM events
GROUP BY bucket
ORDER BY bucket ASC
