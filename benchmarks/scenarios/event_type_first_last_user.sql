-- ordered: true
SELECT event_type,
       argMin(user_id, id) AS first_user_id,
       argMax(user_id, id) AS last_user_id,
       argMax(value, id) AS latest_value
FROM events
GROUP BY event_type
ORDER BY event_type
