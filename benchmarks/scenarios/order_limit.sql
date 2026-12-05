-- ordered: true
SELECT id, ts, user_id, value
FROM events
ORDER BY value DESC, id ASC
LIMIT 20
