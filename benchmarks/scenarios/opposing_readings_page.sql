-- ordered: true
SELECT id, v01, v10
FROM wide_events
WHERE v01 < 100 AND v10 >= 950
ORDER BY id
LIMIT 20
