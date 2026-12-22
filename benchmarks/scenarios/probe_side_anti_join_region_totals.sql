-- ordered: true
SELECT u.region AS region,
       count() AS event_count,
       avg(e.value) AS avg_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.user_id NOT IN (
    SELECT user_id FROM events WHERE value >= 999.8
)
GROUP BY u.region
ORDER BY region
