-- ordered: true
SELECT event_type, countIf(JSONExtractInt(payload, 'user') > 0) AS with_user, count() AS event_count
FROM (
    SELECT event_type, if(id % 5 = 0, '{}', concat('{"user":', toString(user_id), '}')) AS payload
    FROM events
) AS messages
GROUP BY event_type
ORDER BY event_type
