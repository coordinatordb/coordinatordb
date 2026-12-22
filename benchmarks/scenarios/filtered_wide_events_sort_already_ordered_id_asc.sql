-- ordered: true
SELECT id, v01, v05, v12
FROM wide_events
WHERE v05 < 60
ORDER BY id ASC
