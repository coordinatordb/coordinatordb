-- ordered: true
SELECT event_type,
       countIf(JSONHas(payload, 'meta', 'user')) AS with_user,
       count() AS row_count
FROM (
    SELECT event_type,
           if(id % 3 = 0, '{}', concat('{"meta":{"user":', toString(user_id), '}}')) AS payload
    FROM events
) AS t
GROUP BY event_type
ORDER BY event_type
