-- ordered: true
SELECT count() AS matched_rows,
       avg(v05) AS avg_v05,
       sum(v06) AS sum_v06,
       max(v19) AS max_v19
FROM wide_events
WHERE v01 BETWEEN 100 AND 400
  AND v02 BETWEEN 200 AND 500
  AND v03 BETWEEN 300 AND 600
  AND v04 BETWEEN 400 AND 700
