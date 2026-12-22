-- ordered: false
SELECT avg(coalesce(
           CASE WHEN v01 >= 250 THEN v01 END,
           CASE WHEN v05 >= 250 THEN v05 END,
           v10
       )) AS mean_fallback
FROM wide_events
