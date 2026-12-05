-- ordered: true
SELECT user_id
FROM events
WHERE event_type IN ('event_07', 'event_23')
GROUP BY user_id
HAVING uniqExact(event_type) = 2
ORDER BY user_id
