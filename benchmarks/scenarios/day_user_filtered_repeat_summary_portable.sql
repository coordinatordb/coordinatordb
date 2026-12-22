-- ordered: true
SELECT day,
       count(*) AS active_users,
       max(event_count) AS peak_events
FROM (
    SELECT CAST(ts AS DATE) AS day,
           user_id,
           count(*) AS event_count
    FROM events
    WHERE value >= 800
    GROUP BY CAST(ts AS DATE), user_id
) AS ud
GROUP BY day
ORDER BY day
