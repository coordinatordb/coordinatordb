-- ordered: false
SELECT sum(event_count) AS event_count_total
FROM (
    SELECT count() AS event_count FROM events WHERE value < 10
    UNION ALL
    SELECT count() AS event_count FROM events WHERE value >= 990
) AS tails
