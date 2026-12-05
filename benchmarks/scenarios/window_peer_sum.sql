-- ordered: false
SELECT count() AS row_count, sum(peer_total) AS total_value
FROM (
    SELECT sum(value) OVER (
        PARTITION BY event_type ORDER BY user_id
        RANGE BETWEEN CURRENT ROW AND CURRENT ROW
    ) AS peer_total
    FROM events
) AS event_windows
