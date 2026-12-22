-- ordered: true
SELECT
    JSONLength(concat('{"id":', toString(user_id), if(value >= 250, ',"a":1', ''), if(value >= 500, ',"b":2', ''), if(value >= 750, ',"c":3}', '}'))) AS key_count,
    count() AS event_count,
    avg(value) AS avg_value
FROM events
GROUP BY key_count
ORDER BY key_count
