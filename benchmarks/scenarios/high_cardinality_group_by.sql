-- ordered: false
SELECT count() AS group_count, sum(group_id) AS group_sum
FROM (SELECT id AS group_id FROM events GROUP BY id)
