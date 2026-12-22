-- ordered: true
SELECT e.event_type AS event_type,
       count() AS matched_rows,
       sum(e.value) AS sum_event_val,
       avg(w.v01) AS avg_v01
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 600 AND w.v01 >= 400 AND w.v02 <= 600
GROUP BY e.event_type
ORDER BY event_type
