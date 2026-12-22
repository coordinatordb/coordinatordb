-- ordered: true
SELECT
    length(concat('tag/', event_type, '/', CAST(user_id AS VARCHAR))) AS byte_len,
    count(*) AS cnt
FROM events
GROUP BY byte_len
ORDER BY byte_len ASC
