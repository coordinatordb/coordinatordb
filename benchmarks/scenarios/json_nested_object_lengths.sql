-- ordered: true
SELECT JSONLength(concat('{"meta":{"type":"', event_type, '"},"user":', toString(user_id), if(value >= 800, ',"alert":[1,2]}', '}'))) AS field_count,
       count() AS event_count
FROM events
GROUP BY field_count
ORDER BY field_count
