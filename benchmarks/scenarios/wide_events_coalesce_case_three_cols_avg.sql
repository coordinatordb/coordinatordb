-- ordered: true
SELECT avg(coalesce(
           CASE WHEN v01 < 150 THEN NULL ELSE v01 END,
           CASE WHEN v05 < 150 THEN NULL ELSE v05 END,
           v10
       )) AS mean_fallback
FROM wide_events
