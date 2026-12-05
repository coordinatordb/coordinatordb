-- ordered: true
SELECT id, v03, v11, v19
FROM wide_events
WHERE id IN (1, 257, 8193, 65537)
ORDER BY id
