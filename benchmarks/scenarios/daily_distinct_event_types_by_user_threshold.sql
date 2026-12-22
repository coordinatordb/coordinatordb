-- ordered: true
SELECT toDate(ts) AS day,
       count(DISTINCT user_id) AS unique_users,
       count(DISTINCT event_type) AS unique_types,
       sum(value) AS high_value_sum
FROM events
WHERE value >= 900
GROUP BY day
ORDER BY day
