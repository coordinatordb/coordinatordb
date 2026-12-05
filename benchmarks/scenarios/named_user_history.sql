-- ordered: true
SELECT e.id AS event_id, e.ts AS event_time, e.value AS event_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE u.name = 'user_42'
ORDER BY e.ts, e.id
LIMIT 20
