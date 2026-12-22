-- ordered: false
SELECT count(*) AS matched_rows,
       coalesce(sum(v04), 0.0) AS sum_v04
FROM wide_events
WHERE v01 BETWEEN 300 AND 700
  AND v02 BETWEEN 400 AND 800
  AND v03 BETWEEN 100 AND 500
