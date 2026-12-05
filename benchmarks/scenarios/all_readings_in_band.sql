-- ordered: false
SELECT count() AS row_count
FROM wide_events
WHERE arrayAll(v -> v >= 200 AND v < 800, [v01, v02, v03])
