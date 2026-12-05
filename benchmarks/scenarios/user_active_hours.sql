-- ordered: true
SELECT user_id, arraySort(groupUniqArray(toHour(ts))) AS active_hours
FROM events
GROUP BY user_id
ORDER BY user_id
LIMIT 500
