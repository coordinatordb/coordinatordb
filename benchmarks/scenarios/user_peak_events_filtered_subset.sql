-- ordered: true
SELECT
    e.event_type,
    count(*) AS cnt,
    avg(e.value) AS avg_peak
FROM events AS e
INNER JOIN (
    SELECT user_id, max(value) AS peak_val
    FROM events
    WHERE value >= 500
    GROUP BY user_id
) AS peaks ON e.user_id = peaks.user_id AND e.value = peaks.peak_val
WHERE e.value >= 500
GROUP BY e.event_type
ORDER BY e.event_type ASC
