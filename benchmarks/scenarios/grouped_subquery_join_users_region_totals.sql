-- ordered: true
SELECT
    u.region,
    count(*) AS users_cnt,
    sum(t.cnt) AS total_events,
    sum(t.total_val) AS sum_val
FROM (
    SELECT user_id, count(*) AS cnt, sum(value) AS total_val
    FROM events
    WHERE value >= 500
    GROUP BY user_id
) AS t
INNER JOIN users AS u ON t.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
