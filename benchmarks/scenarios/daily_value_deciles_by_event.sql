-- ordered: true
SELECT toDate(ts) AS day,
       quantileExact(0.1)(value) AS p10,
       quantileExact(0.5)(value) AS p50,
       quantileExact(0.9)(value) AS p90
FROM events
WHERE event_type IN ('event_01', 'event_02', 'event_03')
GROUP BY day
ORDER BY day
