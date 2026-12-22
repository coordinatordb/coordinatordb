-- ordered: true
SELECT
    u.region,
    count() AS active_users
FROM users AS u
LEFT SEMI JOIN (
    SELECT user_id
    FROM events
    WHERE event_type = 'event_05' AND value >= 950
) AS m ON u.id = m.user_id
GROUP BY u.region
ORDER BY u.region ASC
