-- ordered: false
SELECT count() AS row_count, sum(next_value) AS next_value_sum
FROM (
    SELECT lead(value, 2, -1.0) OVER (PARTITION BY user_id ORDER BY ts DESC, id DESC) AS next_value
    FROM events
) AS future_events
