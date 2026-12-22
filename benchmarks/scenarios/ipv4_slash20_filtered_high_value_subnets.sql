-- ordered: true
SELECT toString(subnet) AS network, count() AS row_count, avg(value) AS avg_value
FROM (
    SELECT toIPv4(toUInt32(167772160 + bitAnd(id, 16773120))) AS subnet, value
    FROM events
    WHERE value >= 750
) AS subnet_events
GROUP BY subnet
ORDER BY row_count DESC, network ASC
LIMIT 50
