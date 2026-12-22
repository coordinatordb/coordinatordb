-- ordered: false
SELECT avg(coalesce(
           CASE WHEN v01 < 300 THEN NULL ELSE v01 END,
           CASE WHEN v02 < 300 THEN NULL ELSE v02 END,
           500.0
       )) AS mean_fallback
FROM wide_events
