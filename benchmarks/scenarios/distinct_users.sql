-- ordered: false
SELECT count(DISTINCT user_id) AS user_count, count(DISTINCT event_type) AS event_type_count
FROM events
