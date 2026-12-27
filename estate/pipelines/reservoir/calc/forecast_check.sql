-- Each forecast against the days there is production for.
-- Used by forecast_check.sql, which stores the rows of the last SELECT.

-- The simulator counts days from the one it starts on. The file has that day as
-- numbers: the day, the month and the year.
CREATE TEMP TABLE nordhavet.gold.starts AS
SELECT
  run,
  make_date(
    CAST(MAX(CASE WHEN element_index = 2 THEN value END) AS INT),
    CAST(MAX(CASE WHEN element_index = 1 THEN value END) AS INT),
    CAST(MAX(CASE WHEN element_index = 0 THEN value END) AS INT)
  ) AS start_day
FROM nordhavet.bronze.forecasts_startdat
GROUP BY run;

-- A column per well becomes a row per well.
CREATE TEMP TABLE nordhavet.gold.forecast AS
SELECT v.run, 'NH-21' AS well, date_add(s.start_day, CAST(v.time AS INT)) AS day, CAST(v.wopr_nh_21 AS DOUBLE) AS oil_sm3
FROM nordhavet.bronze.forecasts_vectors v
JOIN nordhavet.gold.starts s ON s.run = v.run
UNION ALL
SELECT v.run, 'NH-22', date_add(s.start_day, CAST(v.time AS INT)), CAST(v.wopr_nh_22 AS DOUBLE)
FROM nordhavet.bronze.forecasts_vectors v
JOIN nordhavet.gold.starts s ON s.run = v.run;

SELECT
  run,
  well,
  days,
  CAST(forecast AS DECIMAL(12,1))                          AS forecast_sm3,
  CAST(made AS DECIMAL(12,1))                              AS made_sm3,
  CAST(100 * (forecast - made) / made AS DECIMAL(6,2))     AS off_percent,
  CASE
    WHEN abs(100 * (forecast - made) / made) <= $close_percent THEN 'good'
    WHEN forecast > made THEN 'too high'
    ELSE 'too low'
  END                                                      AS verdict
FROM (
  SELECT f.run, f.well, COUNT(*) AS days, SUM(f.oil_sm3) AS forecast, SUM(CAST(p.oil_sm3 AS DOUBLE)) AS made
  FROM nordhavet.gold.forecast f
  JOIN nordhavet.gold.fact_production p ON p.well_no = f.well AND p.production_day = f.day
  GROUP BY f.run, f.well
) c;
