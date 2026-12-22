-- ordered: true
SELECT type_cnt, count() AS user_count
FROM (
    SELECT user_id, count(DISTINCT event_type) AS type_cnt
    FROM events
    WHERE value >= 700
    GROUP BY user_id
) AS per_user
GROUP BY type_cnt
ORDER BY type_cnt
