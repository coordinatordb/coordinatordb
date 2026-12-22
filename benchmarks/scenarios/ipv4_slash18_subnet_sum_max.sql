-- ordered: true
SELECT toString(subnet) AS network, count() AS row_count, sum(value) AS total_value, max(value) AS max_value
FROM (
    SELECT toIPv4(toUInt32(167772160 + bitAnd(id, 16760832))) AS subnet, value
    FROM events
) AS subnet_events
GROUP BY subnet
ORDER BY network
LIMIT 64
