-- ordered: true
SELECT event_type,
       count() AS row_count,
       sum(JSONExtractInt(concat('{"meta":{"user":', toString(user_id), ',"id":', toString(id), '}}'), 'meta', 'id')) AS id_sum
FROM events
WHERE value >= 500
GROUP BY event_type
ORDER BY event_type
