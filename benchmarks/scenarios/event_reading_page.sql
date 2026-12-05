-- ordered: true
SELECT e.id AS event_id, e.event_type AS event_type,
       w.v03 AS reading_03, w.v17 AS reading_17
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.id BETWEEN 2501 AND 2550
ORDER BY e.id
