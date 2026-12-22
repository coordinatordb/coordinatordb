-- ordered: true
SELECT day,
       count() AS active_users,
       max(event_count) AS peak_user_events
FROM (
    SELECT toDate(ts) AS day,
           user_id,
           count() AS event_count
    FROM events
    WHERE value >= 800
    GROUP BY day, user_id
) AS user_days
GROUP BY day
ORDER BY day
