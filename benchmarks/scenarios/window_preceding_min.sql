-- ordered: true
SELECT count() AS row_count, sum(rolling_min) AS min_sum
FROM (
    SELECT min(value) OVER (
        PARTITION BY user_id
        ORDER BY id
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ) AS rolling_min
    FROM events
) AS event_windows
