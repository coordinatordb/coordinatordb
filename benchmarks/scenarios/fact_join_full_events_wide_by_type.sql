-- ordered: true
SELECT e.event_type AS event_type,
       count() AS matched_rows,
       avg(e.value + w.v01) AS avg_combined,
       min(w.v10) AS min_v10
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE w.v01 >= 250
GROUP BY e.event_type
ORDER BY event_type
