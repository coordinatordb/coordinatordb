-- ordered: true
SELECT region, count() AS user_count
FROM users
WHERE id NOT IN (
    SELECT user_id FROM events
    WHERE ts >= toDateTime('2024-01-10 00:00:00')
      AND ts < toDateTime('2024-01-20 00:00:00')
      AND value >= 992
)
GROUP BY region
ORDER BY region
