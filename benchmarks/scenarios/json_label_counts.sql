-- ordered: true
SELECT JSONExtractString(concat('{"type":"', event_type, '"}'), 'type') AS label,
       count() AS event_count
FROM events
GROUP BY label
ORDER BY label
