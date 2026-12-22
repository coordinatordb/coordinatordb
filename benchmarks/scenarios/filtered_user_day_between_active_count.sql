-- ordered: true
SELECT count() AS active_user_days
FROM (
    SELECT user_id, toDate(ts) AS day
    FROM events
    WHERE value BETWEEN 800 AND 950
    GROUP BY user_id, day
    HAVING count() >= 2
) AS pairs
