-- ordered: true
SELECT event_type, count(*) AS cnt, avg(value) AS avg_val
FROM events
WHERE value < 80 OR value >= 920
GROUP BY event_type
ORDER BY event_type ASC
