-- ordered: true
SELECT event_type, count() AS row_count, sum(val) AS total_extracted
FROM (
    SELECT event_type,
           JSONExtractInt(concat('{"u":', toString(user_id), ',"v":', toString(toUInt32(value)), '}'), 'v') AS val
    FROM events
    WHERE id % 4 = 0
) AS parsed
WHERE val >= 500
GROUP BY event_type
ORDER BY event_type
