-- ordered: false
SELECT avg(coalesce(if(v01 < 100, NULL, v01),
                    if(v10 < 100, NULL, v10), v19)) AS mean_reading
FROM wide_events
