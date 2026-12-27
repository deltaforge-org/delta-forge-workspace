-- The first version of the month's volumes was sent by mistake, and nobody may
-- see it.
--
-- FORGET takes out the rows a table has of a file and keeps the file out for as
-- long as it is as it is. The file stays in landing. Older versions of the table
-- still have the rows until VACUUM has removed them.

FLOW production_volumes
  TYPE orc
  SOURCE nh_files PATH 'landing/operations/allocation'
  INTO nordhavet.bronze.production_volumes
  WITH (
    FILE_PATTERN = 'volumes_*.orc',
    EVOLVE       = 'strict',
    FORGET       = 'volumes_202603_v1.orc'
  );
