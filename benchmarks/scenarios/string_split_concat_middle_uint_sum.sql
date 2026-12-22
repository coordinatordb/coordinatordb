-- ordered: false
SELECT sum(toUInt64(splitByChar('-', label)[2])) AS bucket_sum
FROM (
    SELECT concat('pfx-', toString(user_id % 1000), '-sfx') AS label
    FROM events
    WHERE value >= 200
) AS tagged_events
