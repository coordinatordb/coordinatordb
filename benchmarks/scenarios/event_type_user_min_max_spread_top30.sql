-- ordered: true
SELECT event_type,
       user_id,
       count() AS event_count,
       min(value) AS min_val,
       max(value) AS max_val
FROM events
WHERE value >= 700
GROUP BY event_type, user_id
ORDER BY event_count DESC, event_type ASC, user_id ASC
LIMIT 30
