-- ordered: true
SELECT u.region AS region,
       count() AS diverse_users
FROM (
    SELECT user_id, count(DISTINCT event_type) AS type_cnt
    FROM events
    WHERE value >= 500
    GROUP BY user_id
    HAVING count(DISTINCT event_type) >= 10
) AS active
INNER JOIN users AS u ON active.user_id = u.id
GROUP BY u.region
ORDER BY region
