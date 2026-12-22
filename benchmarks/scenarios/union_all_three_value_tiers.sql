-- ordered: true
SELECT tier, count(*) AS cnt, sum(value) AS total_val, avg(value) AS avg_val
FROM (
    SELECT 'low' AS tier, value FROM events WHERE value < 300
    UNION ALL
    SELECT 'mid' AS tier, value FROM events WHERE value >= 300 AND value < 700
    UNION ALL
    SELECT 'high' AS tier, value FROM events WHERE value >= 700
) AS tiers
GROUP BY tier
ORDER BY tier
