-- Holds the tables of drilling to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_drilling
  DESCRIPTION 'Compares the tables of drilling with rows worked out without DeltaForge'
  TAGS 'check', 'drilling'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.gold.slots
FLOW expected_slots
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.slots
  COLUMNS (
    day DATE,
    well STRING,
    slot STRING,
    east_m DECIMAL(10,2),
    north_m DECIMAL(10,2)
  )
  WITH (FILE_PATTERN = 'slots.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT well, slot, east_m, north_m
  FROM nordhavet.expected.slots
  WHERE day = $day
),
has AS (
  SELECT well, slot, east_m, north_m
  FROM nordhavet.gold.slots
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.well_path
FLOW expected_well_path
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.well_path
  COLUMNS (
    day DATE,
    well STRING,
    station_no INT,
    md_m DECIMAL(9,2),
    inclination_deg DECIMAL(9,2),
    azimuth_deg DECIMAL(9,2),
    tvd_m DECIMAL(9,2),
    tvdss_m DECIMAL(9,2),
    east_m DECIMAL(10,2),
    north_m DECIMAL(10,2),
    dogleg_deg_30m DECIMAL(9,2)
  )
  WITH (FILE_PATTERN = 'well_path.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT well, station_no, md_m, inclination_deg, azimuth_deg, tvd_m, tvdss_m, east_m, north_m, dogleg_deg_30m
  FROM nordhavet.expected.well_path
  WHERE day = $day
),
has AS (
  SELECT well, station_no, CAST(md_m AS DECIMAL(9,2)) AS md_m, CAST(inclination_deg AS DECIMAL(9,2)) AS inclination_deg, CAST(azimuth_deg AS DECIMAL(9,2)) AS azimuth_deg, CAST(tvd_m AS DECIMAL(9,2)) AS tvd_m, CAST(tvdss_m AS DECIMAL(9,2)) AS tvdss_m, CAST(east_m AS DECIMAL(10,2)) AS east_m, CAST(north_m AS DECIMAL(10,2)) AS north_m, CAST(dogleg_deg_30m AS DECIMAL(9,2)) AS dogleg_deg_30m
  FROM nordhavet.gold.well_path
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.closest_approach
FLOW expected_closest_approach
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.closest_approach
  COLUMNS (
    day DATE,
    well STRING,
    other_well STRING,
    distance_m DECIMAL(9,2),
    md_m DECIMAL(9,2)
  )
  WITH (FILE_PATTERN = 'closest_approach.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT well, other_well, distance_m, md_m
  FROM nordhavet.expected.closest_approach
  WHERE day = $day
),
has AS (
  SELECT well, other_well, distance_m, md_m
  FROM nordhavet.gold.closest_approach
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
