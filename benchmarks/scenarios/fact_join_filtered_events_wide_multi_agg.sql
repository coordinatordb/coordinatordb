-- ordered: true
SELECT e.event_type AS event_type,
       count(*) AS matched_rows,
       avg(w.v01) AS avg_v01,
       avg(w.v10) AS avg_v10,
       max(w.v19) - min(w.v19) AS v19_span
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 950
GROUP BY e.event_type
ORDER BY e.event_type
