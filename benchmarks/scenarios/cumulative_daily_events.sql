-- ordered: true
SELECT toDate(ts) AS day,
       sum(count()) OVER (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS events_to_date
FROM events
GROUP BY day
ORDER BY day
