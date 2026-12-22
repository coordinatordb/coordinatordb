-- ordered: true
SELECT count() AS matched_rows,
       avg(e.value * w.v02) AS avg_product,
       sum(w.v10) AS sum_v10
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.value >= 750
  AND u.region IN ('region_01', 'region_02', 'region_03', 'region_04')
