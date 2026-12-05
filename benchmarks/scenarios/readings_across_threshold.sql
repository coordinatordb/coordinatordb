-- ordered: false
SELECT count() AS row_count
FROM wide_events
WHERE (v01 < 500) != (v02 < 500)
