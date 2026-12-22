-- ordered: true
SELECT e.event_type AS event_type,
       count() AS row_count,
       sum(e.value) AS total_value,
       avg(e.value) AS avg_value
FROM events AS e
LEFT JOIN (
    SELECT id, region
    FROM users
    WHERE id <= 5000
) AS u ON e.user_id = u.id
WHERE e.value >= 600
GROUP BY e.event_type
ORDER BY event_type
