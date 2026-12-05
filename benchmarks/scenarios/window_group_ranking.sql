-- ordered: true
SELECT event_type, count() AS event_count,
       rank() OVER (ORDER BY count() DESC) AS activity_rank,
       dense_rank() OVER (ORDER BY count() DESC) AS activity_dense_rank
FROM events
WHERE value >= 775.125
GROUP BY event_type
ORDER BY activity_rank, event_type
