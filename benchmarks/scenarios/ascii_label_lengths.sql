-- ordered: true
SELECT lengthUTF8(concat('cafe/', event_type, '/', toString(user_id))) AS characters,
       count() AS label_count
FROM events
GROUP BY characters
ORDER BY characters
