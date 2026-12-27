-- What comes in:  landing/erp, the files taken over from the ERP
-- What it makes:  archive/erp.zip, what came in the last 31 days in one archive
--
-- OPERATION = 'zip' puts the files of a folder in one archive, with their
-- folders. The archive is written anew when a file in it is new or changed.

PIPELINE archive_deliveries
  DESCRIPTION 'The files of the ERP in one archive'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'files', 'archive'
  LIFECYCLE DEVELOPMENT;

FLOW erp_archive
  TYPE copy
  SOURCE nh_files PATH 'landing/erp'
  INTO nh_files PATH 'archive'
  WITH (
    OPERATION            = 'zip',
    ZIP_NAME             = 'erp.zip',
    MODIFIED_WITHIN_DAYS = 31
  );
