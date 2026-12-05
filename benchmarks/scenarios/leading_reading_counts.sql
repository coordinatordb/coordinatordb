-- ordered: true
SELECT CASE WHEN v01 >= v10 AND v01 >= v19 THEN 'v01'
            WHEN v10 >= v19 THEN 'v10'
            ELSE 'v19' END AS leading_column,
       count() AS row_count
FROM wide_events
GROUP BY leading_column
ORDER BY leading_column
