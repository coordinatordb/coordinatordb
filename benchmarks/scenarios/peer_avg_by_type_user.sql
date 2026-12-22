-- ordered: false
SELECT count() AS row_count, sum(peer_avg) AS total_avg
FROM (
    SELECT avg(value) OVER (
        PARTITION BY event_type ORDER BY user_id
        RANGE BETWEEN CURRENT ROW AND CURRENT ROW
    ) AS peer_avg
    FROM events
) AS event_windows
