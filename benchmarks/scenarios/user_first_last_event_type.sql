-- ordered: true
SELECT user_id,
       argMin(event_type, id) AS first_event_type,
       argMax(event_type, id) AS last_event_type,
       count() AS event_count
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 100
