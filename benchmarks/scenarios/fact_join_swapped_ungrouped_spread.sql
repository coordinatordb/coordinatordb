-- ordered: false
SELECT count() AS matched_rows,
       avg(e.value * 0.5 + w.v04) AS avg_blend,
       max(w.v18) AS max_v18
FROM wide_events AS w
INNER JOIN events AS e ON w.id = e.id
WHERE w.v01 >= 500 AND e.value <= 250
