-- ordered: true
SELECT id, v01, v05, v10, v15, v19
FROM wide_events
WHERE v03 > 500000
ORDER BY id
LIMIT 1000
