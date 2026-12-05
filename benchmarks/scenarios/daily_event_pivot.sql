-- ordered: true
SELECT toDate(ts) AS day,
       sumIf(value, event_type = 'event_01') AS type_01_total,
       sumIf(value, event_type = 'event_12') AS type_12_total,
       sumIf(value, event_type = 'event_23') AS type_23_total
FROM events
GROUP BY day
ORDER BY day
