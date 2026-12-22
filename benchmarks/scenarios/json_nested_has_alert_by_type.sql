-- ordered: true
SELECT
    event_type,
    countIf(JSONHas(concat('{"meta":{"type":"', event_type, '"},"user":', toString(user_id), if(value >= 850, ',"alert":[1,2]}', '}')), 'alert') = 1) AS alert_count,
    count() AS total_count
FROM events
GROUP BY event_type
ORDER BY event_type
