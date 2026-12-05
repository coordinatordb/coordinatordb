-- ordered: true
SELECT event_type, uniqExactMerge(user_state) AS distinct_users
FROM (
    SELECT event_type, toDate(ts) AS day, uniqExactState(user_id) AS user_state
    FROM events
    GROUP BY event_type, day
) AS daily_users
GROUP BY event_type
ORDER BY event_type
