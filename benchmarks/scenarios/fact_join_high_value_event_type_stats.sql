-- ordered: true
SELECT e.event_type AS event_type,
       count(*) AS matched_rows,
       avg(e.value + w.v01) AS avg_combined,
       max(w.v19) AS max_v19
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 900 AND w.v01 >= 500
GROUP BY e.event_type
ORDER BY e.event_type
