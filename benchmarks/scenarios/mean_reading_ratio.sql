-- ordered: false
SELECT avg(v01 / nullIf(v19, 0.0)) AS mean_ratio
FROM wide_events
