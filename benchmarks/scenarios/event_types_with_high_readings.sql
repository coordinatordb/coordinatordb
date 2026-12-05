-- ordered: true
SELECT e.event_type AS event_type, count() AS event_count, avg(e.value) AS mean_event_value
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE w.v07 >= 900
GROUP BY e.event_type
ORDER BY event_type
