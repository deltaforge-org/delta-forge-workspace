-- What comes in:  landing/operations/stores/stock_<yyyyMMdd>.csv, the store room
--                 of the platform as it is counted every evening: a row for each
--                 part that is on a shelf, all of them, every time
-- What it makes:  nordhavet.bronze.stock_lists, every list as it came, so that
--                 anybody can see how fast a part is used, and
--                 nordhavet.silver.spare_parts, each part as it is now
--
-- A list has every part there is, so one that is not on it is used up. The lists
-- lie in bronze one after another, though, and a part that is used up is still in
-- all the older ones. DATASET_COLUMN names the evening a row is from, and
-- DATASETS = 'full' says that each evening is a full list: the newest says what
-- there is.
--
-- Without it the flow takes the rows of an evening for the changes of that
-- evening, as hired_items.sql has them, and takes a part for gone only when no list
-- has it. The two look the same, row by row, so somebody has to say which it is.
--
-- What to look for, day by day:
--   27 March  eight parts
--   30 March  two lists at once, Saturday's and Monday's. The valve actuator is
--             used up on Saturday. An impeller comes aboard that day and is used
--             before Monday. Both are marked (df_deleted_at)
--   31 March  Sunday's list turns up, with the impeller on it. It is older than
--             what we have, so it changes nothing, and the impeller stays gone.
--             A coupling for pump B is new
--   1 April   the supply boat has a new valve actuator. Its mark is taken off, and
--             it goes back to the shelf the old one was on

PIPELINE spare_parts
  DESCRIPTION 'What is in the store room of the platform'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW stock_lists
  TYPE csv
  SOURCE nh_files PATH 'landing/operations/stores'
  INTO nordhavet.bronze.stock_lists
  COLUMNS (
    counted_on DATE,
    part_no    STRING,
    quantity   INT
  )
  WITH (FILE_PATTERN = 'stock_*.csv');

-- A part that is used up is marked and keeps its shelf, so the next one is put
-- where people look for it. Its counted_on is the evening it was first missed.
-- DELETE_LIMIT is not given: a list that has lost more than 20 percent of the
-- parts was cut short, and takes none of them out.
FLOW spare_parts
  TYPE table
  SOURCE nordhavet.bronze.stock_lists
  INTO nordhavet.silver.spare_parts
  COLUMNS (
    df_file_path      EXCLUDE,
    df_file_name      EXCLUDE,
    df_file_size      EXCLUDE,
    df_file_modified  EXCLUDE,
    df_dataset        EXCLUDE,
    df_ingestion_time EXCLUDE,
    df_row_number     EXCLUDE
  )
  KEYS (part_no)
  WITH (
    DATASET_COLUMN = 'counted_on',
    DATASETS       = 'full',
    DELETES        = 'mark'
  );
