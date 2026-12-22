-- ordered: true
SELECT user_id
FROM events
WHERE event_type IN ('event_01', 'event_05', 'event_09', 'event_13')
GROUP BY user_id
HAVING count(DISTINCT event_type) = 4
ORDER BY user_id ASC
LIMIT 20
