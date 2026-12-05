-- ordered: false
SELECT count() AS row_count, sum(previous_value) AS previous_value_sum
FROM (
    SELECT lag(value, 1, 0.0) OVER (PARTITION BY user_id ORDER BY ts, id) AS previous_value
    FROM events
) AS event_history
