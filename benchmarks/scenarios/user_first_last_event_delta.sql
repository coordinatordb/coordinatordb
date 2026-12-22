-- ordered: true
SELECT user_id,
       argMax(value, id) - argMin(value, id) AS value_delta,
       count() AS event_count
FROM events
GROUP BY user_id
ORDER BY value_delta DESC, user_id ASC
LIMIT 50
