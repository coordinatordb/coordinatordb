-- ordered: true
SELECT *
FROM wide_events
WHERE id >= 20001 AND id < 40001
ORDER BY id
