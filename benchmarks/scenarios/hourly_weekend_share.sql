-- ordered: true
SELECT toHour(ts) AS hour_of_day, countIf(toDayOfWeek(ts) >= 6) / count() AS weekend_share
FROM events
GROUP BY hour_of_day
ORDER BY hour_of_day
