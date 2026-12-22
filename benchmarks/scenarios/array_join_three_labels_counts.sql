-- ordered: true
SELECT label, count() AS row_count
FROM (
    SELECT arrayJoin([
               event_type,
               concat('c_', toString(user_id % 16)),
               concat('b_', toString(id % 8))
           ]) AS label
    FROM events
    WHERE value >= 500
) AS labeled_events
GROUP BY label
ORDER BY label ASC
