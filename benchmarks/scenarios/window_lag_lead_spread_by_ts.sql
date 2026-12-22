-- ordered: false
SELECT count() AS row_count, sum(abs(next_val - prev_val)) AS total_ts_jump
FROM (
    SELECT
        lag(value, 1, 0.0) OVER (PARTITION BY user_id ORDER BY ts, id) AS prev_val,
        lead(value, 1, 0.0) OVER (PARTITION BY user_id ORDER BY ts, id) AS next_val
    FROM events
) AS ts_lag_lead
