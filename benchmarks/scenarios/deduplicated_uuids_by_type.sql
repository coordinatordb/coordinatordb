-- ordered: true
SELECT event_type,
       uniqExact(toUUID(concat('00000000-0000-4000-8000-', leftPad(toString(user_id), 12, '0')))) AS distinct_users
FROM (
    SELECT DISTINCT event_type, user_id
    FROM events
) AS type_users
GROUP BY event_type
ORDER BY event_type
