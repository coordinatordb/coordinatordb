-- ordered: true
SELECT
    u.region AS region,
    count(*) AS row_count,
    CAST(sum(CASE WHEN e.matched_id > 0 THEN 1 ELSE 0 END) AS BIGINT) AS matched_count
FROM users AS u
LEFT JOIN (
    SELECT id AS matched_id, user_id FROM events WHERE value >= 995
) AS e ON u.id = e.user_id
GROUP BY u.region
ORDER BY u.region
