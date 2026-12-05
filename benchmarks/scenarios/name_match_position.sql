-- ordered: true
SELECT position(name, '42') AS match_position, count() AS user_count
FROM users
WHERE position(name, '42') > 0
GROUP BY match_position
ORDER BY match_position
