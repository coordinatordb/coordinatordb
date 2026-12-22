-- ordered: true
SELECT count() AS row_count, sum(max_val - min_val) AS total_spread
FROM (
    SELECT
        min(value) OVER (PARTITION BY user_id) AS min_val,
        max(value) OVER (PARTITION BY user_id) AS max_val
    FROM events
) AS event_spreads
