-- ordered: true
SELECT u.region AS region,
       count() AS active_user_days,
       avg(d.day_total) AS avg_day_total
FROM (
    SELECT user_id,
           toDate(ts) AS day,
           sum(value) AS day_total
    FROM events
    WHERE value >= 900
    GROUP BY user_id, day
) AS d
INNER JOIN users AS u ON d.user_id = u.id
GROUP BY u.region
ORDER BY region
