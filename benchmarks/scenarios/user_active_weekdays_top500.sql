-- ordered: true
SELECT user_id,
       arraySort(groupUniqArray(toDayOfWeek(ts))) AS active_weekdays,
       count() AS event_count
FROM events
GROUP BY user_id
ORDER BY user_id
LIMIT 500
