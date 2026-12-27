-- Holds the tables of people to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_people
  DESCRIPTION 'Compares the tables of people with rows worked out without DeltaForge'
  TAGS 'check', 'people'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.gold.dim_crew
FLOW expected_dim_crew
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.dim_crew
  COLUMNS (
    day DATE,
    person_no STRING,
    name STRING,
    position STRING,
    company STRING,
    base STRING,
    birth_year INT,
    is_current INT
  )
  WITH (FILE_PATTERN = 'dim_crew.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT person_no, name, position, company, base, birth_year, is_current
  FROM nordhavet.expected.dim_crew
  WHERE day = $day
),
has AS (
  SELECT person_no, name, position, company, base, birth_year, is_current
  FROM nordhavet.gold.dim_crew
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.courses
FLOW expected_courses
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.courses
  COLUMNS (
    day DATE,
    person_no STRING,
    course STRING,
    completed_on DATE,
    valid_years INT,
    valid_to DATE
  )
  WITH (FILE_PATTERN = 'courses.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT person_no, course, completed_on, valid_years, valid_to
  FROM nordhavet.expected.courses
  WHERE day = $day
),
has AS (
  SELECT person_no, course, completed_on, valid_years, valid_to
  FROM nordhavet.silver.courses
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.patient_numbers
FLOW expected_patient_numbers
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.patient_numbers
  COLUMNS (
    day DATE,
    id STRING,
    person_no STRING
  )
  WITH (FILE_PATTERN = 'patient_numbers.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT id, person_no
  FROM nordhavet.expected.patient_numbers
  WHERE day = $day
),
has AS (
  SELECT id, person_no
  FROM nordhavet.silver.patient_numbers
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.health_certificates
FLOW expected_health_certificates
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.health_certificates
  COLUMNS (
    day DATE,
    id STRING,
    status STRING,
    patient_id STRING,
    valid_from DATE,
    valid_to DATE,
    verdict STRING
  )
  WITH (FILE_PATTERN = 'health_certificates.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT id, status, patient_id, valid_from, valid_to, verdict
  FROM nordhavet.expected.health_certificates
  WHERE day = $day
),
has AS (
  SELECT id, status, patient_id, valid_from, valid_to, verdict
  FROM nordhavet.silver.health_certificates
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.lab_results
FLOW expected_lab_results
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.lab_results
  COLUMNS (
    day DATE,
    order_no STRING,
    test_code STRING,
    person_no STRING,
    outside_limits BOOLEAN,
    corrected BOOLEAN,
    reported_at TIMESTAMP
  )
  WITH (FILE_PATTERN = 'lab_results.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT order_no, test_code, person_no, outside_limits, corrected, reported_at
  FROM nordhavet.expected.lab_results
  WHERE day = $day
),
has AS (
  SELECT order_no, test_code, person_no, outside_limits, corrected, reported_at
  FROM nordhavet.silver.lab_results
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.trips
FLOW expected_trips
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.trips
  COLUMNS (
    day DATE,
    trip_no STRING,
    departs_on DATE,
    returns_on DATE,
    heliport STRING,
    person_no STRING,
    cabin STRING,
    lifeboat INT
  )
  WITH (FILE_PATTERN = 'trips.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT trip_no, departs_on, returns_on, heliport, person_no, cabin, lifeboat
  FROM nordhavet.expected.trips
  WHERE day = $day
),
has AS (
  SELECT trip_no, departs_on, returns_on, heliport, person_no, cabin, lifeboat
  FROM nordhavet.silver.trips
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.trip_check
FLOW expected_trip_check
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.trip_check
  COLUMNS (
    day DATE,
    trip_no STRING,
    person_no STRING,
    departs_on DATE,
    returns_on DATE,
    position STRING,
    verdict STRING
  )
  WITH (FILE_PATTERN = 'trip_check.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT trip_no, person_no, departs_on, returns_on, position, verdict
  FROM nordhavet.expected.trip_check
  WHERE day = $day
),
has AS (
  SELECT trip_no, person_no, departs_on, returns_on, position, verdict
  FROM nordhavet.gold.trip_check
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
