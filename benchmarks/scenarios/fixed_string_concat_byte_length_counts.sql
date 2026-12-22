-- ordered: true
SELECT
    length(concat('fx:', toFixedString(event_type, 12), ':', toString(user_id))) AS byte_len,
    count() AS cnt
FROM events
GROUP BY byte_len
ORDER BY byte_len ASC
