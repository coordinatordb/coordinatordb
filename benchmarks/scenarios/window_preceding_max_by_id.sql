-- ordered: false
SELECT count(*) AS row_count, sum(rolling_max) AS max_sum, avg(rolling_max) AS max_avg
FROM (
    SELECT max(value) OVER (
        PARTITION BY user_id
        ORDER BY id
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_max
    FROM events
) AS event_windows
