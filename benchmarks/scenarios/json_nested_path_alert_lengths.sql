-- ordered: true
SELECT
    JSONLength(concat('{"meta":{"type":"', event_type, '"},"user":', toString(user_id), if(value >= 800, ',"alert":[1,2,3]}', ',"alert":[1]}')), 'alert') AS alert_len,
    count() AS event_count
FROM events
GROUP BY alert_len
ORDER BY alert_len
