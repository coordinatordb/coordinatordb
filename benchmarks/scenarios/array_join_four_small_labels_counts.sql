-- ordered: true
SELECT label, count() AS row_count
FROM (
    SELECT arrayJoin([
               event_type,
               concat('u_', toString(user_id % 16)),
               concat('d_', toString(id % 8)),
               concat('p_', leftPad(toString(user_id % 8), 2, '0'))
           ]) AS label
    FROM events
) AS labeled_events
GROUP BY label
ORDER BY label ASC
