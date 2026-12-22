-- ordered: true
SELECT
    event_type,
    count() AS cnt,
    sum(value) AS total_val
FROM events
WHERE event_type LIKE '%07' OR right(event_type, 2) = '15'
GROUP BY event_type
ORDER BY event_type ASC
