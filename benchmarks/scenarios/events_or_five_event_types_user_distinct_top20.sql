-- ordered: true
SELECT user_id, count(DISTINCT event_type) AS types, count(*) AS cnt
FROM events
WHERE event_type = 'event_00'
   OR event_type = 'event_04'
   OR event_type = 'event_08'
   OR event_type = 'event_12'
   OR event_type = 'event_16'
GROUP BY user_id
HAVING count(DISTINCT event_type) = 5
ORDER BY cnt DESC, user_id ASC
LIMIT 20
