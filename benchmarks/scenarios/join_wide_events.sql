-- ordered: true
SELECT e.event_type AS event_type, count() AS row_count, sum(e.value * w.v12) AS weighted_total
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
GROUP BY e.event_type
ORDER BY event_type
