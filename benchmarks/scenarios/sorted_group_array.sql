-- ordered: true
SELECT event_type, groupArraySorted(32)(id) AS first_ids
FROM events
GROUP BY event_type
ORDER BY event_type
