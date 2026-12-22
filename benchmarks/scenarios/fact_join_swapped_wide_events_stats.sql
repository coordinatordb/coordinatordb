-- ordered: true
SELECT e.event_type AS event_type,
       count(*) AS matched_rows,
       sum(w.v02 - e.value) AS net_diff,
       min(w.v10) AS min_v10
FROM wide_events AS w
INNER JOIN events AS e ON w.id = e.id
WHERE w.v01 >= 600 AND e.value >= 800
GROUP BY e.event_type
ORDER BY e.event_type
