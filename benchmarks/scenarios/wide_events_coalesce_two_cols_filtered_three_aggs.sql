-- ordered: false
SELECT count(*) AS cnt,
       min(coalesce(CASE WHEN v01 < 200 THEN NULL ELSE v01 END, v02)) AS min_val,
       max(coalesce(CASE WHEN v03 > 800 THEN NULL ELSE v03 END, v04)) AS max_val,
       avg(coalesce(CASE WHEN v05 < 300 THEN NULL ELSE v05 END, 300.0)) AS avg_val
FROM wide_events
WHERE v19 >= 500
