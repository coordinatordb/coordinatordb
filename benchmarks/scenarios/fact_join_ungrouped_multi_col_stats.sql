-- ordered: false
SELECT count(*) AS matched_rows,
       sum(e.value + w.v01) AS total_combined,
       avg(w.v05 - w.v03) AS avg_wide_diff,
       max(w.v15) AS max_v15
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 750 AND w.v02 <= 400
