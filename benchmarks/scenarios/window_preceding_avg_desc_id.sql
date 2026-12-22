-- ordered: false
SELECT count() AS row_count, sum(rolling_avg) AS avg_sum
FROM (
    SELECT avg(value) OVER (
        PARTITION BY user_id
        ORDER BY id DESC
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ) AS rolling_avg
    FROM events
) AS event_windows
