-- ordered: true
SELECT user_id, event_type, max(value) - min(value) AS val_spread, count(*) AS cnt
FROM events
WHERE value >= 400
GROUP BY user_id, event_type
ORDER BY user_id ASC, event_type ASC
LIMIT 200
