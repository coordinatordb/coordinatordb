-- ordered: true
SELECT u.region, uniqExact(concat('usr-', leftPad(toString(e.user_id), 6, '0'))) AS distinct_codes
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.event_type = 'event_09'
GROUP BY u.region
ORDER BY u.region ASC
