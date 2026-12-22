-- ordered: true
SELECT event_type, count() AS row_count, avg(next_min) AS avg_next_min
FROM (
    SELECT event_type,
           min(value) OVER (
               PARTITION BY event_type ORDER BY ts, id
               ROWS BETWEEN CURRENT ROW AND 7 FOLLOWING
           ) AS next_min
    FROM events
) AS w
GROUP BY event_type
ORDER BY event_type
