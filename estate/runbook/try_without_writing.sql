-- What would a run do?
--
-- DRY_RUN = true reads the files and says what would come of them. Nothing is
-- written, and the flow does not remember that it was asked.

FLOW production_volumes
  TYPE orc
  SOURCE nh_files PATH 'landing/operations/allocation'
  INTO nordhavet.bronze.production_volumes
  WITH (
    FILE_PATTERN = 'volumes_*.orc',
    EVOLVE       = 'strict',
    DRY_RUN      = true
  );
