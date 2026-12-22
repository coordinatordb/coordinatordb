-- ordered: true
SELECT event_type,
       sum(JSONExtractInt(concat('{"user":', toString(user_id), '}'), 'missing')) AS zero_sum,
       sum(JSONExtractInt(concat('{"user":', toString(user_id), '}'), 'user')) AS user_sum
FROM events
GROUP BY event_type
ORDER BY event_type
