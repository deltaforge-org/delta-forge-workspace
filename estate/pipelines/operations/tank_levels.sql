-- What comes in:  landing/operations/tanks/tank=TK-01/levels_<yyyyMMdd>.csv, how
--                 full a storage tank is: a file a day from the gauge of each
--                 tank, with a line for every six hours
-- What it makes:  nordhavet.bronze.tank_levels, a row per tank and time
--
-- A gauge writes what it measures and not which tank it sits on. Only the folder
-- says that. FOLDER_COLUMNS = 'tank' keeps it: the value of the folder
-- tank=TK-01 is the column tank of every row in its files.
--
-- All gauges measure at the same hours, so the time alone does not tell two rows
-- apart. The key is the tank and the time. Without the tank in it, one tank's
-- level would take the place of another's.
--
-- An API that is asked once for each tank has its answers in such folders too,
-- and its flow takes the same line.
--
-- What to look for, day by day:
--   30 March  a third tank is taken in use. Its folder is new, and nothing has to
--             be changed for it
--   31 March  the gauge of TK-02 stood half a metre too high on Monday. Its file
--             comes again, and its four rows are put right

PIPELINE tank_levels
  DESCRIPTION 'How full the storage tanks are, every six hours'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW tank_levels
  TYPE csv
  SOURCE nh_files PATH 'landing/operations/tanks'
  INTO nordhavet.bronze.tank_levels
  COLUMNS (
    measured_at   TIMESTAMP,
    level_m       DECIMAL(6,3),
    temperature_c DECIMAL(4,1)
  )
  KEYS (tank, measured_at)
  WITH (
    FILE_PATTERN   = 'levels_*.csv',
    FOLDER_COLUMNS = 'tank'
  );
