-- ordered: true
SELECT id, user_id, value
FROM events
ORDER BY value DESC, id ASC
LIMIT 100 OFFSET 10000
