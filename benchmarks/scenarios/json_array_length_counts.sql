-- ordered: true
SELECT JSONLength(concat('[', toString(user_id), if(value >= 500, ',1', ''), if(value >= 900, ',2]', ']'))) AS item_count,
       count() AS event_count
FROM events
GROUP BY item_count
ORDER BY item_count
