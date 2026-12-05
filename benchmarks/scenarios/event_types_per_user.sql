-- ordered: true
SELECT user_id, uniqExact(event_type) AS type_count
FROM events
GROUP BY user_id
ORDER BY user_id
