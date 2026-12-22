-- ordered: true
SELECT
    lengthUTF8('μ/' || event_type || '/' || toString(id % 100000)) AS chars,
    count() AS cnt
FROM events
GROUP BY chars
ORDER BY chars ASC
