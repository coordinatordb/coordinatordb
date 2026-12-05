-- ordered: true
SELECT length(arrayIntersect([user_id % 16, id % 11], [toUInt64(2), toUInt64(5), toUInt64(7)])) AS matches,
       count() AS event_count
FROM events
GROUP BY matches
ORDER BY matches
