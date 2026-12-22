-- ordered: true
SELECT id, ts, user_id, value
FROM events
WHERE value >= 800 AND value < 860
ORDER BY ts ASC, id DESC
