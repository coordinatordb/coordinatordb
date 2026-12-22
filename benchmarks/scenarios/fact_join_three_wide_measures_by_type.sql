-- ordered: true
SELECT e.event_type AS event_type,
       count() AS matched_rows,
       sum(w.v01 + w.v02) AS sum_v12,
       avg(e.value - w.v03) AS avg_gap
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 700 AND w.v01 >= 600
GROUP BY e.event_type
ORDER BY event_type
