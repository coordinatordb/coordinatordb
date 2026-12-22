-- ordered: true
SELECT e.event_type AS event_type,
       count(*) AS matched_rows,
       avg(w.v02) AS avg_v02,
       sum(w.v08) AS sum_v08,
       max(w.v16) AS max_v16
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
GROUP BY e.event_type
ORDER BY e.event_type
