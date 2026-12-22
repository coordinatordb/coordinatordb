-- ordered: true
SELECT user_id,
       argMin(event_type, id) AS first_type,
       argMax(event_type, id) AS last_type,
       count() AS cnt
FROM events
WHERE value >= 500
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 100
