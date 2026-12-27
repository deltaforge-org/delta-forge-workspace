-- Load files again that did not change.
--
-- A run takes what is new or changed. To take something again, say which files:
-- RELOAD = 'all', 'held', or names. The days narrow it further: by when a file
-- was written (MODIFIED_FROM, MODIFIED_TO) or by when it was loaded (LOADED_FROM,
-- LOADED_TO). Their rows take the place of the ones that are there, in one
-- commit; nothing is there twice.
--
-- Here: what was loaded on 30 and 31 March, of the files written that week.

FLOW vibration
  TYPE parquet
  SOURCE nh_files PATH 'landing/operations/vibration'
  INTO nordhavet.bronze.vibration
  WITH (
    RECURSIVE     = true,
    FILE_DATE     = 'hive',
    FROM          = '2026-03-23',
    TYPE_WIDENING = false,
    RELOAD        = 'all',
    MODIFIED_FROM = '2026-03-23',
    MODIFIED_TO   = '2026-03-31',
    LOADED_FROM   = '2026-03-30',
    LOADED_TO     = '2026-03-31'
  );
