-- ordered: true
SELECT toUInt32(bitAnd(id, 4294901760)) AS block_id,
       count() AS row_count,
       sum(value) AS total_value,
       min(value) AS min_val,
       max(value) AS max_val
FROM events
GROUP BY block_id
ORDER BY block_id
LIMIT 50
