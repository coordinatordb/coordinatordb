-- ordered: true
SELECT u.region AS region, count() AS user_count
FROM users AS u
WHERE u.id NOT IN (
    SELECT user_id
    FROM events
    WHERE value >= 999.8
)
GROUP BY u.region
ORDER BY region
