-- ordered: true
SELECT day, uniqExactMerge(user_state) AS distinct_users
FROM (
    SELECT toDate(ts) AS day, event_type, uniqExactState(user_id) AS user_state
    FROM events
    GROUP BY day, event_type
) AS event_day_users
GROUP BY day
ORDER BY day
