-- ordered: true
SELECT event_type, uniqExact(user_code) AS distinct_codes
FROM (
    SELECT event_type,
           concat('usr-', leftPad(toString(user_id), 8, '0'), '-v1') AS user_code
    FROM events
    WHERE value >= 500
) AS t
GROUP BY event_type
ORDER BY event_type
