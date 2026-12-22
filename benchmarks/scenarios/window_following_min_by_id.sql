-- ordered: false
SELECT count(*) AS row_count, sum(next_min) AS min_sum, min(next_min) AS global_min
FROM (
    SELECT min(value) OVER (
        PARTITION BY user_id
        ORDER BY id
        ROWS BETWEEN CURRENT ROW AND 6 FOLLOWING
    ) AS next_min
    FROM events
) AS event_windows
