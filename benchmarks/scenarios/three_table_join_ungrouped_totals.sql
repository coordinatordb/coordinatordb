-- ordered: true
SELECT
    count() AS row_count,
    sum(w.v05) AS total_v05,
    avg(w.v15) AS average_v15
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE u.region IN ('region_01', 'region_02', 'region_03', 'region_04')
  AND e.value >= 800
  AND w.v08 < 600
