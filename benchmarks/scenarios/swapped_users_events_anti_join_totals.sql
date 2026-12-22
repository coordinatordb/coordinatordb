-- ordered: true
SELECT u.region AS region,
       e.event_type AS event_type,
       count() AS event_count,
       max(e.value) AS max_value
FROM users AS u
INNER JOIN events AS e ON u.id = e.user_id
WHERE u.id NOT IN (
    SELECT user_id FROM events WHERE value >= 999.5
)
GROUP BY u.region, e.event_type
ORDER BY region, event_type
