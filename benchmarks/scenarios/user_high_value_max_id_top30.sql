-- ordered: true
SELECT user_id,
       count() AS event_count,
       max(id) AS latest_event_id,
       max(value) AS peak_value
FROM events
WHERE value >= 800
GROUP BY user_id
ORDER BY event_count DESC, user_id ASC
LIMIT 30
