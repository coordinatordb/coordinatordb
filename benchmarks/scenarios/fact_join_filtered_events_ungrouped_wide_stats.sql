-- ordered: false
SELECT count(*) AS matched_rows,
       avg(w.v01) AS avg_v01,
       sum(w.v05) AS sum_v05,
       max(w.v12) - min(w.v12) AS v12_span
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 920
