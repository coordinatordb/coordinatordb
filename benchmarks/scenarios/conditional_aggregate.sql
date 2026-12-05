-- ordered: true
SELECT event_type,
       sum(CASE WHEN value >= 500000 THEN value ELSE 0 END) AS high_value_sum,
       sum(CASE WHEN value < 500000 THEN 1 ELSE 0 END) AS low_value_count
FROM events
GROUP BY event_type
ORDER BY event_type
