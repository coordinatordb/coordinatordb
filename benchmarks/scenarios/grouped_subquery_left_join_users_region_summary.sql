-- ordered: true
SELECT
    u.region,
    count(*) AS all_users,
    sum(coalesce(t.high_cnt, 0)) AS total_high
FROM users AS u
LEFT JOIN (
    SELECT user_id, count(*) AS high_cnt
    FROM events
    WHERE value >= 950
    GROUP BY user_id
) AS t ON u.id = t.user_id
GROUP BY u.region
ORDER BY u.region ASC
