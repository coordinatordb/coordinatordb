-- ordered: true
SELECT event_type, countIf(JSONHas(payload, 'device')) AS with_device, count() AS event_count
FROM (
    SELECT event_type, if(id % 5 = 0, '{}', concat('{"user":', toString(user_id), '}')) AS payload
    FROM events
) AS messages
GROUP BY event_type
ORDER BY event_type
