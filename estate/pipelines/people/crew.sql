-- What comes in:  landing/people/crew/crew.csv, the whole crew register, every
--                 day under the same name
-- What it makes:  nordhavet.gold.dim_crew, every version of every person's
--                 position, company and base
--
-- The register has more about people than a report may show. EXCLUDE leaves a
-- column out where the file is read, so the national number, the day of birth,
-- the telephone and the next of kin are in no table and in no version of one.
-- The year of birth is worked out first and kept. The files in landing still
-- hold it all: give few people READ on that folder.
--
-- The columns of the history are called as the reports already know them.
--
-- What to look for, day by day:
--   30 March  one is made shift leader: a new version. Another has a new
--             telephone number, which this table does not have: nothing changes
--   31 March  one has left and one has started
--   1 April   one moves to the base in Bergen

PIPELINE crew
  DESCRIPTION 'The crew dimension, with history and without private details'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'people', 'dimension', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW crew
  TYPE csv
  SOURCE nh_files PATH 'landing/people/crew'
  INTO nordhavet.gold.dim_crew
  COLUMNS (
    person_no   STRING,
    birth_year  INT AS year(CAST(born AS DATE)) VIRTUAL,
    born        EXCLUDE,
    national_id EXCLUDE,
    phone       EXCLUDE,
    next_of_kin EXCLUDE,
    exported_at EXCLUDE
  )
  KEYS (person_no)
  SURROGATE KEY crew_sk FROM nordhavet.keys.crew ON (person_no)
  WITH (
    DELIMITER           = ';',
    HISTORY             = 'scd2',
    TRACKED             = 'position, company, base',
    VALID_FROM_COLUMN   = 'valid_from',
    VALID_TO_COLUMN     = 'valid_to',
    CURRENT_FLAG_COLUMN = 'is_current',
    DELETES             = 'delete'
  );
