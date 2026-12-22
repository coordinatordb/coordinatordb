-- ordered: true
SELECT id, v01, v05, v10, v15
FROM wide_events
WHERE v01 >= 950
ORDER BY v05 DESC, id ASC
