-- ordered: true
SELECT
    floor(value / 200) AS bucket,
    event_type,
    count(*) AS cnt,
    avg(value) AS avg_val
FROM events
GROUP BY bucket, event_type
ORDER BY bucket ASC, event_type ASC
LIMIT 100
