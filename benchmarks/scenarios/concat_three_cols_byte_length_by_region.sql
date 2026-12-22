-- ordered: true
SELECT
    u.region,
    CAST(sum(length(concat(u.region, '/', e.event_type, '/', CAST(e.user_id AS VARCHAR)))) AS BIGINT) AS total_len,
    count(*) AS cnt
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
