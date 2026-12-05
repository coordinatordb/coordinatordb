-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value, avg(value) AS average_value
FROM events
WHERE (user_id % 5 = 0 OR event_type IN ('event_03', 'event_07', 'event_11'))
  AND value BETWEEN 250000 AND 750000
