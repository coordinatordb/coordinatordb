-- ordered: true
SELECT id, value
FROM events
ORDER BY abs(value - 500.0), id
LIMIT 20
