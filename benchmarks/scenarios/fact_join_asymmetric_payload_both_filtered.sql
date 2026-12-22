-- ordered: true
SELECT e.event_type AS event_type,
       count(*) AS matched_rows,
       avg(e.value + w.v01) AS avg_v01_comb,
       sum(w.v02 + w.v03) AS sum_v23,
       max(w.v04) AS max_v04
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 750 AND w.v01 >= 400
GROUP BY e.event_type
ORDER BY e.event_type
