-- ordered: true
SELECT
    length(concat('evt:', event_type, '#', toString(user_id), ':end')) AS byte_len,
    count() AS cnt,
    sum(value) AS total_val
FROM events
WHERE value >= 750
GROUP BY byte_len
ORDER BY byte_len ASC
