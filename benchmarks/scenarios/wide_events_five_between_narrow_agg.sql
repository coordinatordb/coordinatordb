-- ordered: false
SELECT count() AS matched_rows,
       avg(v06) AS avg_v06,
       sum(v07) AS sum_v07,
       max(v18) AS max_v18
FROM wide_events
WHERE v01 BETWEEN 100 AND 450
  AND v02 BETWEEN 200 AND 550
  AND v03 BETWEEN 300 AND 650
  AND v04 BETWEEN 400 AND 750
  AND v05 BETWEEN 500 AND 850
