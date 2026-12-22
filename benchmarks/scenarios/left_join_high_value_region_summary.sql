-- ordered: true
SELECT u.region AS region,
       count() AS total_users,
       coalesce(sum(hi.hi_cnt), 0) AS high_events,
       coalesce(sum(hi.hi_sum), 0.0) AS high_total
FROM users AS u
LEFT JOIN (
    SELECT user_id, count() AS hi_cnt, sum(value) AS hi_sum
    FROM events
    WHERE value >= 990
    GROUP BY user_id
) AS hi ON u.id = hi.user_id
GROUP BY u.region
ORDER BY region
