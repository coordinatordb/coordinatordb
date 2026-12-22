-- ordered: false
SELECT count() AS row_count, sum(abs(next_val - prev_val)) AS total_jump
FROM (
    SELECT
        lag(value, 2, 0.0) OVER (PARTITION BY user_id ORDER BY id) AS prev_val,
        lead(value, 2, 0.0) OVER (PARTITION BY user_id ORDER BY id) AS next_val
    FROM events
) AS lag_lead_windows
