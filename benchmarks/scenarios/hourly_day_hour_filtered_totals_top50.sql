-- ordered: true
SELECT toDate(ts) AS day, toHour(ts) AS hr, count(*) AS cnt, sum(value) AS total_value
FROM events
WHERE value >= 500
GROUP BY day, hr
ORDER BY total_value DESC, day ASC, hr ASC
LIMIT 50
