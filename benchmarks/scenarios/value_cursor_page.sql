-- ordered: true
SELECT id, floor(value) AS whole_value
FROM events
WHERE floor(value) > 500 OR (floor(value) = 500 AND id > 50000)
ORDER BY whole_value, id
LIMIT 20
