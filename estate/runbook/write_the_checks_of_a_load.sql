-- Does the table still hold what the files hold?
--
-- CHECKS writes the statements that say so, one per row, in the column sql. It
-- loads nothing and checks nothing itself: copy the statements into a new
-- script and run them there. It works at any time after a load.
--
-- The first statement holds the rows of every file to those it had when it was
-- loaded, however many files there are, and the second warns of files that are
-- not in. Both stay right as files come, so they can also stand after the FLOW
-- in the pipeline. The others are of the two files CHECKS = 2 asks for, the
-- newest first, with some of their values written in. Name the files to choose
-- them: CHECKS = 'volumes_202603_v*.orc'.

FLOW production_volumes
  TYPE orc
  SOURCE nh_files PATH 'landing/operations/allocation'
  INTO nordhavet.bronze.production_volumes
  WITH (
    FILE_PATTERN = 'volumes_*.orc',
    EVOLVE       = 'strict',
    CHECKS       = 2
  );
