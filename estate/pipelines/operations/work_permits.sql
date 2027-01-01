-- What comes in:  landing/operations/permits/permits_<yyyyMMdd>.csv, what changed
--                 in the register of work permits: a row per change (I a new
--                 permit, U a changed one, T the whole register was emptied),
--                 with only the values that changed, and when it happened
-- What it makes:  nordhavet.bronze.permit_changes, every change as it was sent,
--                 nordhavet.silver.work_permits, each permit as it is now, and
--                 nordhavet.silver.work_permits_dropped, the rows that a rule
--                 left out, with the name of the rule
--
-- Nobody works on the platform without a permit, so whoever reads this table has
-- to trust it. The rules say what a row must be, next to the load itself.
--
-- A changed permit comes with its number, the time and what is new, and the rest
-- is empty. IGNORE_NULLS says that an empty value means "not changed", so the
-- table keeps what it knew. Without it the first change would wipe out the area
-- and the hours of the permit. An empty value breaks no rule then either.
--
-- The register is emptied at the end of every quarter. One row says so, with no
-- number of a permit in it, and TRUNCATE_WHEN says which row that is. What was in
-- the table is marked as gone, and the permits that are still open come anew.
--
-- What to look for, day by day:
--   27 March  four permits come and three are in the table. PTW-1044 ends before
--             it begins: it is in work_permits_dropped. PTW-1043 is for 14
--             people, more than a team should be: it is in, and it is counted
--   30 March  PTW-1044 comes right, and is in. Three permits have a new status
--             and nothing else, and keep their area and hours
--   31 March  a file of our other platform, Isbre B, lies in the folder. It is
--             held as a whole, with the reason, and our own file loads
--   1 April   the quarter is over. All five are marked as gone (df_deleted_at),
--             and PTW-1045 is there again a minute later, since its job goes on

PIPELINE work_permits
  DESCRIPTION 'Work permits of the platform, each held to the rules'
  SCHEDULE 'nordhavet_evening', 'permits_arrive'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'silver'
  LIFECYCLE DEVELOPMENT;

-- One row of another platform says that the file is not ours, so the rule lets
-- nothing of it in. The other files of the evening are loaded.
FLOW permit_changes
  TYPE csv
  SOURCE nh_files PATH 'landing/operations/permits'
  INTO nordhavet.bronze.permit_changes
  COLUMNS (
    permit_no  STRING,
    people     INT,
    valid_from TIMESTAMP,
    valid_to   TIMESTAMP,
    changed_at TIMESTAMP
  )
  CONSTRAINT our_platform EXPECT (platform = 'Isbre A') ON VIOLATION FAIL UPDATE
  WITH (FILE_PATTERN = 'permits_*.csv');

-- The first rule leaves a row out. The second only counts, since a large team is
-- allowed and somebody wants to know how often it happens.
FLOW work_permits
  TYPE table
  SOURCE nordhavet.bronze.permit_changes
  INTO nordhavet.silver.work_permits
  COLUMNS (
    op                EXCLUDE,       -- TRUNCATE_WHEN reads it all the same
    platform          EXCLUDE,
    df_file_path      EXCLUDE,
    df_file_name      EXCLUDE,
    df_file_size      EXCLUDE,
    df_file_modified  EXCLUDE,
    df_dataset        EXCLUDE,
    df_ingestion_time EXCLUDE,
    df_row_number     EXCLUDE
  )
  KEYS (permit_no)
  CONSTRAINT ends_after_it_begins EXPECT (valid_to > valid_from) ON VIOLATION DROP ROW
  CONSTRAINT small_team           EXPECT (people <= 12)
  WITH (
    DATASET_COLUMN = 'changed_at',
    IGNORE_NULLS   = '*',
    TRUNCATE_WHEN  = 'op = ''T'''
  );

-- How many rows broke each rule, run by run:
--
--   SELECT run, rule_name, rows_checked, rows_broken
--   FROM flow_rules('nordhavet.silver.work_permits')
--   ORDER BY run, rule_name;
