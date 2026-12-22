-- ordered: true
SELECT
    u.region,
    count() AS user_cnt,
    sum(p.max_val) AS sum_max,
    sum(p.cnt) AS sum_cnt
FROM (
    SELECT user_id, max(value) AS max_val, count() AS cnt
    FROM events
    WHERE value >= 700
    GROUP BY user_id
) AS p
INNER JOIN users AS u ON p.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
