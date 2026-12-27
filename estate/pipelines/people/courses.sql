-- What comes in:  landing/people/courses/courses_<yyyyMMdd>.csv, courses that
--                 were completed
-- What it makes:  nordhavet.silver.courses, a row per person and course with the
--                 day it runs out
--
-- valid_to is not in the file. It is worked out from two columns that are, as
-- the rows are read.

PIPELINE courses
  DESCRIPTION 'Safety courses and when they run out'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'people', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW courses
  TYPE csv
  SOURCE nh_files PATH 'landing/people/courses'
  INTO nordhavet.silver.courses
  COLUMNS (
    person_no    STRING,
    completed_on DATE FORMAT 'dd.MM.yyyy',
    valid_years  INT,
    valid_to     DATE AS add_months(completed_on, 12 * valid_years) VIRTUAL
  )
  KEYS (person_no, course)
  WITH (FILE_PATTERN = 'courses_*.csv');
