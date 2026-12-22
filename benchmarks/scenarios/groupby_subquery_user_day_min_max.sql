-- ordered: true
SELECT
    user_id % 32 AS bucket,
    count(*) AS users_in_bucket,
    max(last_day) AS latest_day
FROM (
    SELECT
        user_id,
        min(day) AS first_day,
        max(day) AS last_day
    FROM (
        SELECT user_id, toDate(ts) AS day
        FROM events
        GROUP BY user_id, toDate(ts)
    ) AS g
    GROUP BY user_id
) AS u
GROUP BY bucket
ORDER BY bucket ASC
