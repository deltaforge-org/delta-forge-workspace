-- Holds the tables of licences to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_licences
  DESCRIPTION 'Compares the tables of licences with rows worked out without DeltaForge'
  TAGS 'check', 'licences'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.bronze.licences
FLOW expected_licences
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.licences
  COLUMNS (
    day DATE,
    licence STRING,
    holder STRING,
    valid_to STRING,
    area_km2 DECIMAL(10,3)
  )
  WITH (FILE_PATTERN = 'licences.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT licence, holder, valid_to, area_km2
  FROM nordhavet.expected.licences
  WHERE day = $day
),
has AS (
  SELECT licence, holder, valid_to, area_km2
  FROM nordhavet.bronze.licences
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.well_licence
FLOW expected_well_licence
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.well_licence
  COLUMNS (
    day DATE,
    well STRING,
    licence STRING,
    holder STRING,
    from_md_m DECIMAL(9,2),
    to_md_m DECIMAL(9,2)
  )
  WITH (FILE_PATTERN = 'well_licence.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT well, licence, holder, from_md_m, to_md_m
  FROM nordhavet.expected.well_licence
  WHERE day = $day
),
has AS (
  SELECT well, licence, holder, from_md_m, to_md_m
  FROM nordhavet.gold.well_licence
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
