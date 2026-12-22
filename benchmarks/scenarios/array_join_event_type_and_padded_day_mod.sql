-- ordered: true
SELECT label, count() AS cnt
FROM (
    SELECT arrayJoin([
               event_type,
               concat('m_', leftPad(toString(user_id % 32), 3, '0'))
           ]) AS label
    FROM events
    WHERE value >= 250
) AS labeled
GROUP BY label
ORDER BY label ASC
