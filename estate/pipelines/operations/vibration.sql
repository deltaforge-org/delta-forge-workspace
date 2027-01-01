-- What comes in:  landing/operations/vibration/year=2026/month=03/day=27/pumps.parquet,
--                 how much the export pumps shake, every 15 minutes
-- What it makes:  nordhavet.bronze.vibration, a row per pump and time
--
-- The day is in the names of the folders, as a data lake has them. FILE_DATE =
-- 'hive' reads it there, and FROM leaves out the days before the logger was in
-- use.
--
-- After some months people ask for the hours (vibration_hourly.sql) and no longer
-- for every reading. Then a person empties this table with DELETE FROM. A flow
-- fills a table again that something else has emptied, from every file it held.
-- WHEN_EMPTIED = 'keep' says that it was meant: only the days that come after are
-- loaded.
--
-- What to look for, day by day:
--   27 March  six days are delivered, and the four from 23 March on are loaded
--   31 March  new software in the logger sends the level as DOUBLE, where it was
--             FLOAT. The column is widened, and no value is changed by it.
--             TYPE_WIDENING = false does that by writing the table anew, since
--             a program that reads it does not know Delta's own widening yet

PIPELINE vibration
  DESCRIPTION 'Vibration and bearing temperature of the export pumps'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW vibration
  TYPE parquet
  SOURCE nh_files PATH 'landing/operations/vibration'
  INTO nordhavet.bronze.vibration
  WITH (
    RECURSIVE     = true,
    FILE_DATE     = 'hive',
    FROM          = '2026-03-23',
    TYPE_WIDENING = false,
    WHEN_EMPTIED  = 'keep'
  );
