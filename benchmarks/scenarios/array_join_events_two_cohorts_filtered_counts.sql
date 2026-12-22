-- ordered: true
SELECT label, count() AS cnt
FROM (
    SELECT arrayJoin([
               concat('a-', toString(user_id % 24)),
               concat('b-', toString(id % 12))
           ]) AS label
    FROM events
    WHERE value >= 700
) AS labeled
GROUP BY label
ORDER BY label ASC
