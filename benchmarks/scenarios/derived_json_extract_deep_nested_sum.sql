-- ordered: true
SELECT event_type,
       sum(JSONExtractInt(payload, 'a', 'b', 'c')) AS total_u
FROM (
    SELECT event_type,
           concat('{"a":{"b":{"c":', toString(user_id), '}}}') AS payload
    FROM events
) AS t
GROUP BY event_type
ORDER BY event_type
