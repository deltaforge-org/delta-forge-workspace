-- Holds the tables of seismic to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_seismic
  DESCRIPTION 'Compares the tables of seismic with rows worked out without DeltaForge'
  TAGS 'check', 'seismic'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.gold.line_check
FLOW expected_line_check
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.line_check
  COLUMNS (
    day DATE,
    line STRING,
    traces INT,
    without_position INT,
    furthest_m DECIMAL(9,2),
    dead_traces INT,
    first_dead_shot INT,
    mean_amplitude DECIMAL(9,1),
    verdict STRING
  )
  WITH (FILE_PATTERN = 'line_check.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT line, traces, without_position, furthest_m, dead_traces, first_dead_shot, mean_amplitude, verdict
  FROM nordhavet.expected.line_check
  WHERE day = $day
),
has AS (
  SELECT line, traces, without_position, furthest_m, dead_traces, first_dead_shot, mean_amplitude, verdict
  FROM nordhavet.gold.line_check
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
