-- ordered: true
SELECT
    event_type,
    floor(value) AS whole_val,
    count() AS cnt
FROM events
WHERE value >= 900
GROUP BY event_type, whole_val
ORDER BY cnt DESC, event_type ASC, whole_val ASC
LIMIT 50
