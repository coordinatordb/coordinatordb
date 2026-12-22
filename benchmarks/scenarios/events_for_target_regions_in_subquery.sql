-- ordered: true
SELECT event_type,
       count() AS event_count,
       sum(value) AS total_value
FROM events
WHERE user_id IN (
    SELECT id FROM users WHERE region IN ('eu-west', 'ap-south')
)
GROUP BY event_type
ORDER BY event_type
