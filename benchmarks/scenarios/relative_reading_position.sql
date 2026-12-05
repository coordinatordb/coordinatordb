-- ordered: false
SELECT avg((v10 - least(v01, v19)) / nullIf(abs(v19 - v01), 0.0)) AS mean_position
FROM wide_events
