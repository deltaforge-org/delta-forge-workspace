-- Holds the tables of reservoir to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_reservoir
  DESCRIPTION 'Compares the tables of reservoir with rows worked out without DeltaForge'
  TAGS 'check', 'reservoir'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.gold.oil_in_place
FLOW expected_oil_in_place
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.oil_in_place
  COLUMNS (
    day DATE,
    map_file STRING,
    contact_m DECIMAL(9,2),
    crest_m DECIMAL(9,2),
    rock_million_m3 DECIMAL(12,3),
    net_to_gross DECIMAL(6,4),
    porosity DECIMAL(6,4),
    oil_million_sm3 DECIMAL(12,3)
  )
  WITH (FILE_PATTERN = 'oil_in_place.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT map_file, contact_m, crest_m, rock_million_m3, net_to_gross, porosity, oil_million_sm3
  FROM nordhavet.expected.oil_in_place
  WHERE day = $day
),
has AS (
  SELECT map_file, contact_m, crest_m, rock_million_m3, net_to_gross, porosity, oil_million_sm3
  FROM nordhavet.gold.oil_in_place
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.forecast_check
FLOW expected_forecast_check
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.forecast_check
  COLUMNS (
    day DATE,
    run STRING,
    well STRING,
    days INT,
    forecast_sm3 DECIMAL(12,1),
    made_sm3 DECIMAL(12,1),
    off_percent DECIMAL(6,2),
    verdict STRING
  )
  WITH (FILE_PATTERN = 'forecast_check.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT run, well, days, forecast_sm3, made_sm3, off_percent, verdict
  FROM nordhavet.expected.forecast_check
  WHERE day = $day
),
has AS (
  SELECT run, well, days, forecast_sm3, made_sm3, off_percent, verdict
  FROM nordhavet.gold.forecast_check
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
