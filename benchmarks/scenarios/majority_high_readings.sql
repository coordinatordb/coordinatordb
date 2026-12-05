-- ordered: false
SELECT count() AS row_count
FROM wide_events
WHERE arrayCount(v -> v >= 500, [v01, v07, v19]) >= 2
