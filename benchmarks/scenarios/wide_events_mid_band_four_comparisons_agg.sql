-- ordered: false
SELECT count() AS matched_rows,
       avg(v05) AS avg_v05,
       min(v10) AS min_v10,
       max(v15) AS max_v15
FROM wide_events
WHERE v01 >= 250 AND v02 <= 750 AND v03 >= 300 AND v04 <= 700
