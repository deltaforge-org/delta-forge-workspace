-- Holds the tables of ground to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_ground
  DESCRIPTION 'Compares the tables of ground with rows worked out without DeltaForge'
  TAGS 'check', 'ground'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.qc.ground_findings
FLOW expected_ground_findings
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.ground_findings
  COLUMNS (
    day DATE,
    file_name STRING,
    severity STRING,
    rule_id STRING
  )
  WITH (FILE_PATTERN = 'ground_findings.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT file_name, severity, rule_id
  FROM nordhavet.expected.ground_findings
  WHERE day = $day
),
has AS (
  SELECT split_part(replace(file_path, '\', '/'), '/', -1) AS file_name, severity, rule_id
  FROM nordhavet.qc.ground_findings
  WHERE outcome = 'fail'
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.ground_strength
FLOW expected_ground_strength
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.ground_strength
  COLUMNS (
    day DATE,
    place STRING,
    top_m DECIMAL(9,2),
    base_m DECIMAL(9,2),
    readings INT,
    stones INT,
    strength_top_kpa DECIMAL(9,1),
    strength_base_kpa DECIMAL(9,1),
    weakest_kpa DECIMAL(9,1)
  )
  WITH (FILE_PATTERN = 'ground_strength.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT place, top_m, base_m, readings, stones, strength_top_kpa, strength_base_kpa, weakest_kpa
  FROM nordhavet.expected.ground_strength
  WHERE day = $day
),
has AS (
  SELECT place, top_m, base_m, readings, stones, strength_top_kpa, strength_base_kpa, weakest_kpa
  FROM nordhavet.gold.ground_strength
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
