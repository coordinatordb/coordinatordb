-- ordered: false
SELECT count() AS row_count
FROM wide_events
WHERE v02 BETWEEN v01 AND v03
