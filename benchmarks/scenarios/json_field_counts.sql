-- ordered: true
SELECT JSONLength(concat('{"user":', toString(user_id),
                         if(value >= 900, ',"high":true}', '}'))) AS field_count,
       count() AS event_count
FROM events
GROUP BY field_count
ORDER BY field_count
