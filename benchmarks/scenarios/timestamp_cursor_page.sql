-- ordered: true
SELECT ts, id, user_id
FROM events
WHERE (ts, id) > (toDateTime('2024-01-01 00:16:37'), 2)
ORDER BY ts, id
LIMIT 20
