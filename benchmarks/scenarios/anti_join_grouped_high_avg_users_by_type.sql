-- ordered: true
SELECT
    e.event_type,
    count() AS cnt,
    avg(e.value) AS avg_val
FROM events AS e
LEFT ANTI JOIN (
    SELECT user_id
    FROM events
    GROUP BY user_id
    HAVING avg(value) >= 505.0
) AS m ON e.user_id = m.user_id
GROUP BY e.event_type
ORDER BY e.event_type ASC
