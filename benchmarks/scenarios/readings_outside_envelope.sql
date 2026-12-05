-- ordered: false
SELECT count() AS outside_count
FROM wide_events
WHERE v10 < least(v01, v19) OR v10 > greatest(v01, v19)
