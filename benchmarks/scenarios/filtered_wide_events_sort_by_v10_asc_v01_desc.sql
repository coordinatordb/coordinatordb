-- ordered: true
SELECT id, v01, v10, v19
FROM wide_events
WHERE v10 < 50
ORDER BY v10 ASC, v01 DESC, id ASC
