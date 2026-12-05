-- ordered: true
SELECT toDate(ts) AS day,
       toInt64(countIf(toHour(ts) < 12)) - toInt64(countIf(toHour(ts) >= 12)) AS morning_surplus
FROM events
GROUP BY day
ORDER BY day
