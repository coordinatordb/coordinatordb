-- ordered: false
SELECT min(v01) AS first_min, max(v01) AS first_max,
       min(v19) AS last_min, max(v19) AS last_max
FROM wide_events
