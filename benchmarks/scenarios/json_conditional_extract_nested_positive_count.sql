-- ordered: true
SELECT event_type,
       countIf(JSONExtractInt(payload, 'meta', 'user') > 10000) AS high_user_count,
       count() AS row_count
FROM (
    SELECT event_type,
           if(id % 3 = 0, '{}', concat('{"meta":{"user":', toString(user_id), '}}')) AS payload
    FROM events
    WHERE value >= 250
) AS t
GROUP BY event_type
ORDER BY event_type
