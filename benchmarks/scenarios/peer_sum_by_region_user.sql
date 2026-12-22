-- ordered: false
SELECT count() AS row_count, sum(peer_total) AS total_value
FROM (
    SELECT sum(e.value) OVER (
        PARTITION BY u.region ORDER BY e.user_id
        RANGE BETWEEN CURRENT ROW AND CURRENT ROW
    ) AS peer_total
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
) AS joined_windows
