-- ordered: true
SELECT
    CAST(floor(value / 250) AS INTEGER) - 2 AS signed_q,
    event_type,
    count(*) AS cnt,
    min(value) AS min_val,
    max(value) AS max_val
FROM events
WHERE value >= 150
GROUP BY signed_q, event_type
ORDER BY signed_q ASC, event_type ASC
LIMIT 100
