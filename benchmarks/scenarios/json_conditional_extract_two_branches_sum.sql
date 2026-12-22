-- ordered: true
SELECT event_type,
       sum(JSONExtractInt(payload, 'k')) AS total_k
FROM (
    SELECT event_type,
           if(id % 2 = 0, concat('{"k":', toString(user_id), '}'), concat('{"k":', toString(id), '}')) AS payload
    FROM events
    WHERE value >= 500
) AS t
GROUP BY event_type
ORDER BY event_type
