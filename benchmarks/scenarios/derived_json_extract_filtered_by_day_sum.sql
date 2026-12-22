-- ordered: true
SELECT day,
       count() AS row_count,
       sum(JSONExtractInt(payload, 'val')) AS total_val
FROM (
    SELECT toDate(ts) AS day,
           concat('{"id":', toString(id), ',"val":', toString(toUInt32(value)), '}') AS payload
    FROM events
    WHERE value >= 400
) AS t
GROUP BY day
ORDER BY day
