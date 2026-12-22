-- ordered: true
SELECT count() AS diverse_user_days
FROM (
    SELECT user_id, toDate(ts) AS day
    FROM events
    WHERE value >= 800
    GROUP BY user_id, day
    HAVING count(DISTINCT event_type) >= 3
) AS pairs
