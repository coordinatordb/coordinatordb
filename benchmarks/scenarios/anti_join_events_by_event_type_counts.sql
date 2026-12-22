-- ordered: true
SELECT
    e.event_type,
    count() AS cnt,
    avg(e.value) AS avg_value
FROM events AS e
LEFT ANTI JOIN (
    SELECT id AS user_id
    FROM users
    WHERE region = 'region_00'
) AS m ON e.user_id = m.user_id
GROUP BY e.event_type
ORDER BY e.event_type ASC
