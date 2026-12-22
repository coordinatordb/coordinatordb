-- ordered: true
SELECT
    event_type,
    min(day) AS first_day,
    max(day) AS last_day,
    uniqExact(user_id) AS distinct_users
FROM (
    SELECT DISTINCT event_type, toDate(ts) AS day, user_id
    FROM events
) AS d
GROUP BY event_type
ORDER BY event_type ASC
