-- ordered: true
SELECT event_type, uniqExact(toUUID(uuid_text)) AS distinct_users
FROM (
    SELECT event_type, concat('00000000-0000-4000-8000-', leftPad(toString(user_id), 12, '0')) AS uuid_text
    FROM events
) AS user_keys
GROUP BY event_type
ORDER BY event_type
