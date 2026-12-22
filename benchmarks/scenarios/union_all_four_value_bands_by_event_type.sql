-- ordered: true
SELECT event_type, count(*) AS cnt, avg(value) AS avg_val
FROM (
    SELECT event_type, value FROM events WHERE value < 50
    UNION ALL
    SELECT event_type, value FROM events WHERE value >= 250 AND value < 300
    UNION ALL
    SELECT event_type, value FROM events WHERE value >= 600 AND value < 650
    UNION ALL
    SELECT event_type, value FROM events WHERE value >= 950
) AS t
GROUP BY event_type
ORDER BY event_type ASC
