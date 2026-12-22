-- ordered: true
SELECT grp, count(*) AS cnt, sum(value) AS total_val
FROM (
    SELECT 'a' AS grp, value FROM events WHERE event_type = 'event_01'
    UNION ALL
    SELECT 'b' AS grp, value FROM events WHERE event_type = 'event_07'
    UNION ALL
    SELECT 'c' AS grp, value FROM events WHERE event_type = 'event_23'
) AS g
GROUP BY grp
ORDER BY grp
