-- ordered: false
SELECT count() AS mismatch_count
FROM wide_events
WHERE floor(v01 / 100) != floor(v10 / 100) AND floor(v10 / 100) != floor(v19 / 100)
