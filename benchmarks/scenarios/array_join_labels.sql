-- ordered: true
SELECT label, count() AS row_count
FROM (
    SELECT arrayJoin([event_type, concat('cohort_', toString(user_id % 16))]) AS label
    FROM events
) AS labeled_events
GROUP BY label
ORDER BY label
