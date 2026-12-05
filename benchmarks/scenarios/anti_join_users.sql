-- ordered: true
SELECT u.region AS region, count() AS user_count
FROM users AS u
LEFT ANTI JOIN (
    SELECT user_id
    FROM events
    WHERE value >= 200 AND value < 207
) AS m ON u.id = m.user_id
GROUP BY u.region
ORDER BY region
