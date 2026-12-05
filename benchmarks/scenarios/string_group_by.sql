-- ordered: true
SELECT substring(event_type, 7, 2) AS event_suffix,
       count() AS row_count, avg(value) AS average_value
FROM events
GROUP BY event_suffix
ORDER BY event_suffix
