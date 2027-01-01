-- What comes in:  the laboratory's water analyses, CSV files on its SFTP server
-- What it makes:  nordhavet.bronze.water_samples, a row per sample
--
-- Run 1_laboratory_server.sql first: it says which server this needs.
--
-- The laboratory clears its folder every quarter, so the files are taken over
-- first and the table is loaded from our copy. A run takes the files that are
-- new or changed since the last one and opens no other.
--
-- Try it: correct a value in the file on the server and run this again. The
-- sample's row changes, and no other.

PIPELINE water_samples
  DESCRIPTION 'Water analyses of the laboratory, from its SFTP server'
  TAGS 'wells', 'bronze', 'sftp'
  LIFECYCLE DEVELOPMENT;

FLOW water_sample_files
  TYPE copy
  SOURCE nh_laboratory PATH '.'
  INTO nh_files PATH 'laboratory/water_samples'
  WITH (
    FILE_PATTERN = 'water_samples_*.csv',
    OVERWRITE    = true    -- a corrected file takes the place of the first
  );

FLOW water_samples
  TYPE csv
  SOURCE nh_files PATH 'laboratory/water_samples'
  INTO nordhavet.bronze.water_samples
  KEYS (sample_no);
