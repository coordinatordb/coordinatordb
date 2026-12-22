-- ordered: true
SELECT user_id,
       count() AS high_events,
       sum(value) AS high_total
FROM events
WHERE value >= 850
GROUP BY user_id
HAVING count() >= 100
ORDER BY high_events DESC, user_id ASC
LIMIT 30
