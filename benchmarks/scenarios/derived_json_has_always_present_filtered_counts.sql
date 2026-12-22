-- ordered: true
SELECT event_type,
       countIf(JSONHas(payload, 'user')) AS has_user,
       avg(value) AS avg_value
FROM (
    SELECT event_type,
           value,
           if(id % 7 = 0, '{}', concat('{"user":', toString(user_id), '}')) AS payload
    FROM events
    WHERE value >= 300
) AS t
GROUP BY event_type
ORDER BY event_type
