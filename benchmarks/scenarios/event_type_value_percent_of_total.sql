-- ordered: true
WITH totals AS (
    SELECT event_type, sum(value) AS total_val
    FROM events
    GROUP BY event_type
)
SELECT event_type,
       total_val,
       total_val / sum(total_val) OVER () AS value_share
FROM totals
ORDER BY event_type
