-- ordered: true
SELECT length(concat('café/', event_type, '/', toString(user_id))) AS byte_length,
       count() AS label_count
FROM events
GROUP BY byte_length
ORDER BY byte_length
