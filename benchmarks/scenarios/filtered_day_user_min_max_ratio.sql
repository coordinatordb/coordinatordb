-- ordered: true
SELECT day,
       count() AS active_users,
       avg(user_total) AS avg_user_total,
       max(user_peak) AS max_user_peak
FROM (
    SELECT toDate(ts) AS day,
           user_id,
           sum(value) AS user_total,
           max(value) AS user_peak
    FROM events
    WHERE value >= 850
    GROUP BY day, user_id
) AS daily_users
GROUP BY day
ORDER BY day
