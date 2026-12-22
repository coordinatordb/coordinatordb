-- ordered: true
SELECT event_type,
       user_id,
       count() AS event_count,
       sum(value) AS total_value
FROM events
WHERE value >= 800
GROUP BY event_type, user_id
ORDER BY total_value DESC, event_type ASC, user_id ASC
LIMIT 40
