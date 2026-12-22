-- ordered: true
SELECT u.region AS region,
       e.event_type AS event_type,
       count() AS event_count,
       avg(e.value) AS avg_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value > (SELECT avg(value) FROM events)
  AND u.region IN ('us-east', 'eu-west', 'ap-south')
GROUP BY u.region, e.event_type
ORDER BY region, event_type
