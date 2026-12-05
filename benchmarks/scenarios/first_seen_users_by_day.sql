-- ordered: true
SELECT first_day, count() AS user_count
FROM (
    SELECT user_id, min(toDate(ts)) AS first_day
    FROM events
    GROUP BY user_id
) AS first_days
GROUP BY first_day
ORDER BY first_day
