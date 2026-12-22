-- ordered: true
SELECT u.region AS region, count() AS user_count
FROM users AS u
WHERE u.id IN (
    SELECT user_id
    FROM events
    WHERE value >= 999.0
)
GROUP BY u.region
ORDER BY region
