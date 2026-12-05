-- ordered: false
SELECT countIf(JSONHas(payload, 'user')) AS with_user, count() AS event_count
FROM (
    SELECT if(id % 5 = 0, '{}', concat('{"user":', toString(user_id), '}')) AS payload
    FROM events
) AS messages
