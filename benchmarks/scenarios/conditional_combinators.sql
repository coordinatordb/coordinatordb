-- ordered: false
SELECT countIf(value >= 900000) AS high_value_count,
       sumIf(value, user_id % 10 = 0) AS selected_user_total,
       avgIf(value, event_type = 'event_07') AS event_average
FROM events
