-- ordered: false
SELECT uniqExact(toUUID(uuid_text)) AS distinct_users
FROM (
    SELECT concat('00000000-0000-4000-8000-', leftPad(toString(user_id), 12, '0')) AS uuid_text
    FROM events
    WHERE value >= 500
) AS user_keys
