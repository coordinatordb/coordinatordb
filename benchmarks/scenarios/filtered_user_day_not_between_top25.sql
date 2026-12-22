-- ordered: true
SELECT user_id,
       toDate(ts) AS day,
       count() AS event_count,
       sum(value) AS total_value
FROM events
WHERE value NOT BETWEEN 150 AND 850
GROUP BY user_id, day
ORDER BY event_count DESC, user_id ASC, day ASC
LIMIT 25
