-- ordered: false
SELECT argMax(id, value) AS highest_value_id,
       argMin(id, value) AS lowest_value_id
FROM events
