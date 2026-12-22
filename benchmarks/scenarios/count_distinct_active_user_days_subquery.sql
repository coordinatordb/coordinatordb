-- ordered: true
SELECT count() AS multi_event_user_days
FROM (
    SELECT user_id, toDate(ts) AS day
    FROM events
    WHERE value >= 900
    GROUP BY user_id, day
    HAVING count() >= 2
) AS active_days
