-- ordered: false
SELECT avg((greatest(v01, v19) - least(v01, v19)) / nullIf(v01 + v19, 0.0)) AS avg_rel_spread
FROM wide_events
