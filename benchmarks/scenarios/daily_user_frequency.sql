-- ordered: true
SELECT day, countIf(event_count = 1) AS single_event_users,
       countIf(event_count > 1) AS repeat_users
FROM (
    SELECT toDate(ts) AS day, user_id, count() AS event_count
    FROM events
    GROUP BY day, user_id
) AS user_days
GROUP BY day
ORDER BY day
