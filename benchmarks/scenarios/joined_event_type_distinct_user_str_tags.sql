-- ordered: true
SELECT e.event_type, uniqExact(toString(e.user_id)) AS distinct_user_strs
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE u.region IN ('region_01', 'region_02', 'region_03')
GROUP BY e.event_type
ORDER BY e.event_type ASC
