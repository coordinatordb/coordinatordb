-- ordered: true
SELECT user_id,
       toDate(ts) AS day,
       count() AS event_count,
       sum(value) AS total_value
FROM events
WHERE value >= 850
GROUP BY user_id, day
ORDER BY total_value DESC, user_id ASC, day ASC
LIMIT 30
