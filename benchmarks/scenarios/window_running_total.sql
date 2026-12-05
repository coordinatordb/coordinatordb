-- ordered: true
SELECT id, event_type, value,
       sum(value) OVER (
           PARTITION BY event_type ORDER BY id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS running_value
FROM events
WHERE id <= 100000
ORDER BY event_type, id
LIMIT 10000
