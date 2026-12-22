-- ordered: true
SELECT event_type,
       count() AS row_count,
       sum(uid) AS uid_sum,
       sum(val) AS val_sum
FROM (
    SELECT event_type,
           JSONExtractInt(concat('{"u":', toString(user_id), ',"v":', toString(toUInt32(value)), '}'), 'u') AS uid,
           JSONExtractInt(concat('{"u":', toString(user_id), ',"v":', toString(toUInt32(value)), '}'), 'v') AS val
    FROM events
) AS t
WHERE val >= 600
GROUP BY event_type
ORDER BY event_type
