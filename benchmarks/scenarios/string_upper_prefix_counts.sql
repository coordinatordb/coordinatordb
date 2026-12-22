-- ordered: true
SELECT upper(substring(event_type, 1, 7)) AS prefix, count() AS row_count, sum(value) AS total_value
FROM events
GROUP BY prefix
ORDER BY prefix
