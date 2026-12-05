-- ordered: true
SELECT user_id, ts, id
FROM events
WHERE user_id IN (18, 4849, 9680)
ORDER BY ts DESC, id
LIMIT 25
