-- ordered: true
SELECT
    event_type,
    countIf(JSONHas(concat('{"user":', toString(user_id), if(value >= 600, ',"tier":"gold"}', ',"tier":"std"}')), 'tier') = 1) AS with_tier,
    countIf(JSONLength(concat('{"user":', toString(user_id), if(value >= 800, ',"vip":1}', '}'))) = 2) AS vip_docs
FROM events
GROUP BY event_type
ORDER BY event_type
