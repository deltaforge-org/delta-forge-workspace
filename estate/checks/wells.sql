-- Holds the tables of wells to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_wells
  DESCRIPTION 'Compares the tables of wells with rows worked out without DeltaForge'
  TAGS 'check', 'wells'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.gold.dim_well
FLOW expected_dim_well
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.dim_well
  COLUMNS (
    day DATE,
    uwi STRING,
    well_name STRING,
    field STRING,
    licence STRING,
    kb_m DECIMAL(6,2),
    td_m DECIMAL(8,2),
    status STRING
  )
  WITH (FILE_PATTERN = 'dim_well.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT uwi, well_name, field, licence, kb_m, td_m, status
  FROM nordhavet.expected.dim_well
  WHERE day = $day
),
has AS (
  SELECT uwi, well_name, field, licence, kb_m, td_m, status
  FROM nordhavet.gold.dim_well
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.qc.logs_findings
FLOW expected_logs_findings
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.logs_findings
  COLUMNS (
    day DATE,
    file_name STRING,
    rule_id STRING,
    severity STRING
  )
  WITH (FILE_PATTERN = 'logs_findings.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT file_name, rule_id, severity
  FROM nordhavet.expected.logs_findings
  WHERE day = $day
),
has AS (
  SELECT split_part(replace(file_path, '\', '/'), '/', -1) AS file_name, rule_id, severity
  FROM nordhavet.qc.logs_findings
  WHERE outcome = 'fail'
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.qc.rules_on_trial_findings
FLOW expected_rules_on_trial_findings
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.rules_on_trial_findings
  COLUMNS (
    day DATE,
    file_name STRING,
    rule_id STRING,
    severity STRING
  )
  WITH (FILE_PATTERN = 'rules_on_trial_findings.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT file_name, rule_id, severity
  FROM nordhavet.expected.rules_on_trial_findings
  WHERE day = $day
),
has AS (
  SELECT split_part(replace(file_path, '\', '/'), '/', -1) AS file_name, rule_id, severity
  FROM nordhavet.qc.rules_on_trial_findings
  WHERE outcome = 'fail'
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.bronze.logs
FLOW expected_logs
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.logs
  COLUMNS (
    day DATE,
    field STRING,
    wellbore STRING,
    run STRING,
    file_name STRING,
    dept DOUBLE,
    gr DOUBLE,
    rhob DOUBLE,
    nphi DOUBLE
  )
  WITH (FILE_PATTERN = 'logs.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT field, wellbore, run, file_name, dept, gr, rhob, nphi
  FROM nordhavet.expected.logs
  WHERE day = $day
),
has AS (
  SELECT field, wellbore, run, df_file_name AS file_name, dept, gr, rhob, nphi
  FROM nordhavet.bronze.logs
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.log_inventory
FLOW expected_log_inventory
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.log_inventory
  COLUMNS (
    day DATE,
    field STRING,
    wellbore STRING,
    run STRING,
    file_name STRING,
    top_m DECIMAL(9,2),
    base_m DECIMAL(9,2),
    depths INT,
    porosity_readings INT,
    gamma_mean DECIMAL(9,2),
    density_mean DECIMAL(9,3),
    warnings INT
  )
  WITH (FILE_PATTERN = 'log_inventory.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT field, wellbore, run, file_name, top_m, base_m, depths, porosity_readings, gamma_mean, density_mean, warnings
  FROM nordhavet.expected.log_inventory
  WHERE day = $day
),
has AS (
  SELECT field, wellbore, run, file_name, top_m, base_m, depths, porosity_readings, gamma_mean, density_mean, warnings
  FROM nordhavet.gold.log_inventory
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
