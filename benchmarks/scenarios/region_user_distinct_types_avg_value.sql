-- ordered: true
SELECT u.region AS region,
       count() AS user_count,
       avg(active.avg_val) AS mean_user_avg
FROM (
    SELECT user_id,
           count(DISTINCT event_type) AS type_cnt,
           avg(value) AS avg_val
    FROM events
    WHERE value >= 400
    GROUP BY user_id
    HAVING count(DISTINCT event_type) >= 12
) AS active
INNER JOIN users AS u ON active.user_id = u.id
GROUP BY u.region
ORDER BY region
