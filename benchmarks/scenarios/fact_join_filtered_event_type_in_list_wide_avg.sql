-- ordered: true
SELECT e.event_type AS event_type,
       count() AS matched_rows,
       avg(w.v03) AS avg_v03,
       max(w.v14) - min(w.v14) AS v14_span
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.event_type IN ('event_01', 'event_03', 'event_05')
GROUP BY e.event_type
ORDER BY event_type
