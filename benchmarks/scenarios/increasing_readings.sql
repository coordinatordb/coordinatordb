-- ordered: false
SELECT count() AS row_count
FROM wide_events
WHERE v01 < v02 AND v02 < v03
