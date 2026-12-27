-- Files were deleted from landing, and their rows should go too.
--
-- A flow keeps the rows of a file that is no longer there: an emptied folder must
-- not empty a table. CLEANUP = true is a person saying that the files are gone on
-- purpose. The run takes their rows out and loads nothing.
--
-- A flow that should always follow its folder has MODE = 'mirror' instead, as
-- pipelines/operations/sensor_readings.sql.

FLOW production_volumes
  TYPE orc
  SOURCE nh_files PATH 'landing/operations/allocation'
  INTO nordhavet.bronze.production_volumes
  WITH (
    FILE_PATTERN = 'volumes_*.orc',
    EVOLVE       = 'strict',
    CLEANUP      = true
  );
