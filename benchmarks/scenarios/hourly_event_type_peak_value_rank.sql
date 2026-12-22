-- ordered: true
WITH hourly AS (
    SELECT toHour(ts) AS hr,
           event_type,
           sum(value) AS total_val
    FROM events
    GROUP BY hr, event_type
)
SELECT hr, event_type, total_val, rnk
FROM (
    SELECT hr,
           event_type,
           total_val,
           rank() OVER (PARTITION BY hr ORDER BY total_val DESC, event_type ASC) AS rnk
    FROM hourly
) AS ranked
WHERE rnk <= 3
ORDER BY hr, rnk, event_type
