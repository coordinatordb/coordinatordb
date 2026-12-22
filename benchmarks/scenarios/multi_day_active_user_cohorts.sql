-- ordered: true
SELECT active_days, count() AS user_count
FROM (
    SELECT user_id, count(DISTINCT toDate(ts)) AS active_days
    FROM events
    WHERE value >= 500
    GROUP BY user_id
) AS user_days
GROUP BY active_days
ORDER BY active_days
