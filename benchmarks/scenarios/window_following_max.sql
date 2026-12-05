-- ordered: false
SELECT count() AS row_count, sum(next_maximum) AS maximum_sum
FROM (
    SELECT max(value) OVER (
        PARTITION BY user_id ORDER BY id
        ROWS BETWEEN CURRENT ROW AND 4 FOLLOWING
    ) AS next_maximum
    FROM events
) AS event_windows
