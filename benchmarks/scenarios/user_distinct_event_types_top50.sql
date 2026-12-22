-- ordered: true
SELECT user_id,
       count(DISTINCT event_type) AS unique_types,
       sum(value) AS total_val
FROM events
WHERE value >= 900
GROUP BY user_id
ORDER BY unique_types DESC, user_id ASC
LIMIT 50
