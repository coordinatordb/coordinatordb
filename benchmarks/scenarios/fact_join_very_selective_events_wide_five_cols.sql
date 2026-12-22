-- ordered: true
SELECT e.event_type AS event_type,
       count() AS matched_rows,
       avg(w.v01) AS avg_v01,
       avg(w.v04) AS avg_v04,
       avg(w.v08) AS avg_v08,
       min(w.v12) AS min_v12,
       max(w.v16) AS max_v16
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 970
GROUP BY e.event_type
ORDER BY event_type
