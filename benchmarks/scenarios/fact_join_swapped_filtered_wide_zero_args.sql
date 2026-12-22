-- ordered: true
SELECT e.event_type AS event_type,
       count() AS matched_rows,
       avg(e.value) AS avg_val,
       max(e.value) AS max_val
FROM wide_events AS w
INNER JOIN events AS e ON w.id = e.id
WHERE w.v01 >= 920
GROUP BY e.event_type
ORDER BY event_type
