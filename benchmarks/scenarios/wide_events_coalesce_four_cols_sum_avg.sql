-- ordered: false
SELECT sum(coalesce(
           CASE WHEN v01 < 250 THEN NULL ELSE v01 END,
           CASE WHEN v03 < 250 THEN NULL ELSE v03 END,
           CASE WHEN v05 < 250 THEN NULL ELSE v05 END,
           v07
       )) AS total_fallback,
       avg(coalesce(
           CASE WHEN v02 > 750 THEN NULL ELSE v02 END,
           v04
       )) AS avg_capped
FROM wide_events
