-- ordered: true
SELECT avg(coalesce(
           if(v01 < 250, NULL, v01),
           if(v02 < 250, NULL, v02),
           if(v03 < 250, NULL, v03),
           v19
       )) AS mean_four_branch
FROM wide_events
