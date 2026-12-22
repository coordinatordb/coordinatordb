-- ordered: true
SELECT
    event_type,
    min(day) AS first_day,
    max(day) AS last_day
FROM (
    SELECT DISTINCT event_type, toDate(ts) AS day
    FROM events
) AS d
GROUP BY event_type
ORDER BY event_type ASC
