-- ordered: true
SELECT id, value
FROM events
WHERE id >= 4090 AND id NOT IN (4091, 4095, 4096, 4097)
ORDER BY id
LIMIT 10
