-- ordered: true
WITH hourly AS (
    SELECT event_type, toHour(ts) AS hr, sum(value) AS total_val
    FROM events
    GROUP BY event_type, hr
),
ranked AS (
    SELECT event_type, hr, total_val,
           row_number() OVER (PARTITION BY event_type ORDER BY total_val DESC, hr ASC) AS rn
    FROM hourly
)
SELECT event_type, hr, total_val, rn
FROM ranked
WHERE rn <= 3
ORDER BY event_type, rn
