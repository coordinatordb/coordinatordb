-- ordered: true
SELECT event_type,
       sum(JSONExtractInt(payload, 'user')) AS total_user,
       count() AS row_count
FROM (
    SELECT event_type,
           if(id % 4 = 0, '{}', concat('{"user":', toString(user_id), '}')) AS payload
    FROM events
) AS t
GROUP BY event_type
ORDER BY event_type
