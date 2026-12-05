-- ordered: true
SELECT id - ((id - 1) % 1000) AS block_start_id, sum(value) AS total_value
FROM events
GROUP BY block_start_id
ORDER BY block_start_id
