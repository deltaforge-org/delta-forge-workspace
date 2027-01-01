-- What comes in:  landing/people/trips/plan_<yyyyMMdd>.csv, who goes offshore
--                 and when, the whole plan every time it changes, and
--                 landing/people/cabins/cabins_<yyyyMMdd>.csv, the cabins the
--                 platform has given out
-- What it makes:  nordhavet.silver.trips, a row per trip and person
--
-- Two flows fill one table. The plan says who goes: a person taken off it is
-- taken out. The platform only adds cabin and lifeboat to rows that are there,
-- MODE = 'update': its list also has visitors, who are no concern of the plan.
--
-- A table is loaded from one set of files, so that it is always known which file
-- a row came from. The platform's lists therefore have a table of their own, and
-- a table flow brings the two columns over.
--
-- Of the visitors we keep nothing. The rule our_people leaves their rows out where
-- the list is read, and KEEP_DROPPED = false says that they are counted and not
-- put aside: rows left out would otherwise be in nordhavet.bronze.cabins_dropped.
--
-- What to look for, day by day:
--   27 March  the cabins are those of the people who are out there now, on a trip
--             that is in no plan any more: no row gets one
--   30 March  14 cabins come, two of them for visitors, and 12 rows get one
--   31 March  the new cook takes the trip of the one who left
--   1 April   one is off sick and off the plan

PIPELINE trips
  DESCRIPTION 'The trip plan, with cabins'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'people', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW trip_plan
  TYPE csv
  SOURCE nh_files PATH 'landing/people/trips'
  INTO nordhavet.silver.trips
  KEYS (trip_no, person_no)
  WITH (
    FILE_PATTERN = 'plan_*.csv',
    DELETES      = 'delete'
  );

FLOW cabins
  TYPE csv
  SOURCE nh_files PATH 'landing/people/cabins'
  INTO nordhavet.bronze.cabins
  COLUMNS (
    cabin    STRING,
    lifeboat INT
  )
  CONSTRAINT our_people EXPECT (person_no LIKE 'NH-%') ON VIOLATION DROP ROW
  WITH (
    FILE_PATTERN = 'cabins_*.csv',
    KEEP_DROPPED = false
  );

FLOW trip_cabins
  TYPE table
  SOURCE nordhavet.bronze.cabins
  INTO nordhavet.silver.trips
  COLUMNS (
    df_file_path      EXCLUDE,
    df_file_name      EXCLUDE,
    df_file_size      EXCLUDE,
    df_file_modified  EXCLUDE,
    df_dataset        EXCLUDE,
    df_ingestion_time EXCLUDE,
    df_row_number     EXCLUDE
  )
  KEYS (trip_no, person_no)
  WITH (MODE = 'update');
