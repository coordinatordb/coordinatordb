-- ordered: false
SELECT sum(lengthUTF8(concat('café/', event_type, '/', toString(user_id)))) AS total_characters
FROM events
