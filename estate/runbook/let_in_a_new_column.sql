-- The volumes of 1 April are held: they have a column nobody told us of.
--
-- The allocation team has now said what gas_lift_sm3 is, and we want it. This is
-- the flow of pipelines/operations/production_volumes.sql with two settings of
-- its own for one run: the held file is taken again, and the table may follow
-- its columns. The pipeline stays strict, so the next surprise is held as well.
--
-- Run it once, and then the batch: fact_production gets the column too.

FLOW production_volumes
  TYPE orc
  SOURCE nh_files PATH 'landing/operations/allocation'
  INTO nordhavet.bronze.production_volumes
  WITH (
    FILE_PATTERN = 'volumes_*.orc',
    EVOLVE       = 'adapt',
    RELOAD       = 'held'
  );
