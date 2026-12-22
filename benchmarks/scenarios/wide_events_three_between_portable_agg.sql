-- ordered: false
SELECT count(*) AS matched_rows,
       avg(v04) AS avg_v04,
       sum(v05) AS sum_v05,
       max(v19) AS max_v19
FROM wide_events
WHERE v01 BETWEEN 100 AND 500
  AND v02 BETWEEN 250 AND 650
  AND v03 BETWEEN 400 AND 800
