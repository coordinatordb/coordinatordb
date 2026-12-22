-- ordered: true
SELECT user_id % 64 AS bucket, count(DISTINCT event_type) AS types, sum(value) AS total_value
FROM events
WHERE event_type IN ('event_02', 'event_06', 'event_10', 'event_14', 'event_18')
GROUP BY bucket
ORDER BY bucket ASC
