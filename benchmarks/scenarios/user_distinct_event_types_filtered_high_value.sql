-- ordered: true
SELECT user_id, count(DISTINCT event_type) AS types, count(*) AS cnt
FROM events
WHERE value >= 500
GROUP BY user_id
HAVING count(DISTINCT event_type) >= 12
ORDER BY types DESC, user_id ASC
LIMIT 20
