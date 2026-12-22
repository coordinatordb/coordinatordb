-- ordered: true
SELECT event_type,
       countIf(JSONHas(payload, 'k2')) AS has_k2,
       count() AS total_rows
FROM (
    SELECT event_type,
           if(id % 4 = 0, '{}', concat('{"k1":', toString(id), ',"k2":', toString(user_id), '}')) AS payload
    FROM events
) AS t
GROUP BY event_type
ORDER BY event_type
