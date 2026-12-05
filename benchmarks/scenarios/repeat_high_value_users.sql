-- ordered: true
SELECT user_id, count() AS high_events
FROM events
WHERE value >= 900
GROUP BY user_id
HAVING count() >= 2
ORDER BY high_events DESC, user_id
LIMIT 20
