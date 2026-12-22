-- ordered: true
SELECT event_type,
       avgWeighted(value, toFloat64(user_id % 17 + 1)) AS weighted_value
FROM events
GROUP BY event_type
ORDER BY event_type
