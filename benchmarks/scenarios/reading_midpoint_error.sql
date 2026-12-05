-- ordered: false
SELECT avg(abs(v10 - (v01 + v19) / 2)) AS mean_absolute_error
FROM wide_events
