-- ordered: false
SELECT sum(arrayElement([v01, v06, v12, v19], (id - 1) % 4 + 1)) AS selected_total
FROM wide_events
