-- ordered: false
SELECT count() AS row_count
FROM wide_events
WHERE v04 < 400 AND v11 >= 500
