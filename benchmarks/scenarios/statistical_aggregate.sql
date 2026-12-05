-- ordered: false
SELECT stddevPop(value) AS value_stddev,
       varSamp(value) AS value_variance,
       corr(value, id) AS value_id_correlation
FROM events
