-- ordered: true
SELECT region, count() AS user_count
FROM users
WHERE id NOT IN (
    SELECT user_id FROM events
    WHERE ts >= toDateTime('2024-01-24 00:00:00') AND value >= 990
)
GROUP BY region
ORDER BY region
