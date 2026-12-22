-- ordered: false
SELECT
    count() AS cnt,
    sum(e.value) AS total_value
FROM events AS e
LEFT SEMI JOIN (
    SELECT user_id
    FROM events
    GROUP BY user_id
    HAVING avg(value) >= 502.0
) AS m ON e.user_id = m.user_id
