-- ordered: true
SELECT
    e.event_type,
    count() AS cnt,
    sum(e.value) AS total_peak
FROM events AS e
INNER JOIN (
    SELECT user_id, max(value) AS peak_val
    FROM events
    WHERE event_type IN ('event_00', 'event_01', 'event_02', 'event_03')
    GROUP BY user_id, event_type
) AS p ON e.user_id = p.user_id AND e.value = p.peak_val
GROUP BY e.event_type
ORDER BY e.event_type ASC
