-- ordered: true
SELECT user_id, count(DISTINCT event_type) AS types, count(*) AS cnt
FROM events
GROUP BY user_id
ORDER BY types DESC, cnt DESC, user_id ASC
LIMIT 20
