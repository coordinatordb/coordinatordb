-- ordered: false
SELECT avg(coalesce(
           CASE WHEN v01 < 300 THEN NULL ELSE v02 END,
           CASE WHEN v03 < 300 THEN NULL ELSE v04 END,
           v05
       )) AS cross_col_avg
FROM wide_events
