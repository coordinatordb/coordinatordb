-- ordered: true
SELECT toDate(ts) AS day, count(*) AS cnt, sum(value) AS total_value
FROM (
    SELECT ts, value FROM events WHERE event_type = 'event_02'
    UNION ALL
    SELECT ts, value FROM events WHERE event_type = 'event_08'
    UNION ALL
    SELECT ts, value FROM events WHERE event_type = 'event_14'
) AS t
GROUP BY day
ORDER BY day ASC
LIMIT 30
