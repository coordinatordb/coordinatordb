-- ordered: true
SELECT id, event_type, ts, value,
       avg(value) OVER (
           PARTITION BY event_type ORDER BY ts, id
           ROWS BETWEEN 7 PRECEDING AND CURRENT ROW
       ) AS moving_average
FROM events
WHERE event_type IN ('event_01', 'event_07', 'event_23', 'event_29')
ORDER BY event_type, ts, id
LIMIT 10000
