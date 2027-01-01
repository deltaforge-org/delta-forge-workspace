-- The table of vibrations has grown, and a question about one pump reads all of it.
--
-- This is the flow of pipelines/operations/vibration.sql with two lines of its
-- own. CLUSTER BY says how the table should lie: the rows of a pump together, in
-- order of time. CHANGE_LAYOUT = true says that the table that is there may be
-- laid out that way. Without it the run stops before it reads a file, and says
-- how the table lies and how the flow says it should.
--
-- To be clustered costs nothing by itself: rows come to lie that way as files
-- are brought together after a load. OPTIMIZE does it at once for all that is
-- there. Those who read the table see the old files until the new ones are in,
-- and a flow that reads on from it does not take the rows for new ones.
--
-- PARTITIONED BY in the place of CLUSTER BY writes every row of the table again
-- in this one run. See first how many: add DRY_RUN = true, which writes nothing.
--
-- Run it once, and write the CLUSTER BY line into the pipeline as well, without
-- the setting: a table that is made anew then lies the same way from its start.

FLOW vibration
  TYPE parquet
  SOURCE nh_files PATH 'landing/operations/vibration'
  INTO nordhavet.bronze.vibration
  CLUSTER BY (pump, measured_at)
  WITH (
    RECURSIVE     = true,
    FILE_DATE     = 'hive',
    FROM          = '2026-03-23',
    TYPE_WIDENING = false,
    WHEN_EMPTIED  = 'keep',
    CHANGE_LAYOUT = true
  );

OPTIMIZE nordhavet.bronze.vibration;
