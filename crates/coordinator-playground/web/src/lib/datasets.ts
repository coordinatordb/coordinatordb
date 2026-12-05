import type { Dataset } from "../types/shell";

export const datasets: Dataset[] = [
  {
    label: "World GDP (CSV URL)",
    queries: [
      "CREATE TABLE world_gdp AS SELECT * FROM url('https://raw.githubusercontent.com/plotly/datasets/master/2014_world_gdp_with_codes.csv', 'csv_with_column_names');",
    ],
  },
  {
    label: "US airport traffic (CSV URL)",
    queries: [
      "CREATE TABLE us_airport_traffic AS SELECT * FROM url('https://raw.githubusercontent.com/plotly/datasets/master/2011_february_us_airport_traffic.csv', 'csv_with_column_names');",
    ],
  },
  {
    label: "Numbers and arithmetic",
    queries: [
      "SELECT number, number * number AS square, sqrt(number) AS root FROM numbers(10);",
      "SELECT number % 3 AS bucket, count() AS rows, sum(number) AS total FROM numbers(100) GROUP BY bucket ORDER BY bucket;",
    ],
  },
  {
    label: "CoordinatorDB catalog",
    queries: [
      "SHOW DATABASES;",
      "SHOW TABLES;",
      "SELECT function_name AS name, summary FROM system.sql_functions ORDER BY name LIMIT 25;",
    ],
  },
];
