-- ordered: true
SELECT
    tag,
    count() AS row_count
FROM (
    SELECT
        arrayJoin([
            event_type,
            concat('bucket_', toString(toUInt32(floor(value / 100)))),
            concat('cohort_', toString(user_id % 8))
        ]) AS tag
    FROM events
) AS expanded_tags
GROUP BY tag
ORDER BY tag
