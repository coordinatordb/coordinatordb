-- ordered: false
SELECT min(value) AS min_value, max(value) AS max_value,
       min(id) AS min_id, max(id) AS max_id
FROM events
