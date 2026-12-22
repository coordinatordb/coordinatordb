-- ordered: true
SELECT count() AS matched_rows,
       avg(v05) AS avg_v05,
       sum(v10) AS sum_v10
FROM wide_events
WHERE v01 >= 250
  AND v02 <= 750
  AND v03 >= 300
  AND v04 <= 700
