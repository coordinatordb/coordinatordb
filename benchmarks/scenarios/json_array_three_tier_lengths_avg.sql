-- ordered: true
SELECT
    JSONLength(concat('["', event_type, '",', toString(user_id), if(value >= 300, ',10', ''), if(value >= 700, ',20]', ']'))) AS arr_len,
    count() AS event_count,
    sum(value) AS total_value
FROM events
GROUP BY arr_len
ORDER BY arr_len
