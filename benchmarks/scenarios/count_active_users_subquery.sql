-- ordered: true
SELECT count() AS heavy_users
FROM (
    SELECT user_id
    FROM events
    WHERE value >= 850
    GROUP BY user_id
    HAVING count() >= 20
) AS filtered_users
