-- ordered: true
SELECT id, ts, user_id, value
FROM events
WHERE value >= 940
ORDER BY ts DESC, id ASC
