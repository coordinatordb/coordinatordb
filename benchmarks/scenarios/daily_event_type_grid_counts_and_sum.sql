-- ordered: true
SELECT
    toDate(ts) AS day,
    event_type,
    count(*) AS cnt,
    sum(value) AS total_val
FROM events
GROUP BY day, event_type
ORDER BY day ASC, event_type ASC
LIMIT 100
