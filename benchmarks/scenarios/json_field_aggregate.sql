-- ordered: false
SELECT sum(JSONExtractInt(payload, 'identity', 'user')) AS user_id_sum
FROM (
    SELECT concat('{"identity":{"user":', toString(user_id), '}}') AS payload
    FROM events
) AS encoded_events
