-- What comes in:  landing/wells/recordings/<field>/<wellbore>/<run>/*.dlis, what
--                 the logging truck recorded, in DLIS
-- What it makes:  nordhavet.bronze.recordings, a row per depth with every channel;
--                 nordhavet.bronze.recording_tools, the tools of the string and
--                 their serial numbers; and nordhavet.bronze.recording_remarks,
--                 what the engineer wrote
--
-- One file, three tables: beside the depths a DLIS file holds sets of objects,
-- and OBJECTS says which set a flow reads, a row per object.
--
-- A LAS file has a number per curve and depth. A recording can have a list of
-- them: the column wf holds a sonic waveform of 24 samples at every depth.
--
-- The LAS files that well_logs.sql loads are made from these, by hand. See
-- log_check.sql for what happens on the way.
--
-- What to look for, day by day:
--   27 March  the first run of NH-21 and of NH-22
--   30 March  the second run of NH-21. The engineer remarks that the tools were
--             stuck

PIPELINE recordings
  DESCRIPTION 'What the logging tools recorded, before anyone edited it'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'wells', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW recordings
  TYPE subsurface
  SOURCE nh_files PATH 'landing/wells/recordings'
  INTO nordhavet.bronze.recordings
  WITH (
    FORMAT      = 'DLIS',
    PARTS       = false,
    PATH_LAYOUT = '{field}/{wellbore}/{run}/{file}',
    KEY         = 'field, wellbore, run'
  );

FLOW recording_tools
  TYPE subsurface
  SOURCE nh_files PATH 'landing/wells/recordings'
  INTO nordhavet.bronze.recording_tools
  WITH (
    FORMAT      = 'DLIS',
    OBJECTS     = 'EQUIPMENT',
    PARTS       = false,
    PATH_LAYOUT = '{field}/{wellbore}/{run}/{file}',
    KEY         = 'field, wellbore, run'
  );

FLOW recording_remarks
  TYPE subsurface
  SOURCE nh_files PATH 'landing/wells/recordings'
  INTO nordhavet.bronze.recording_remarks
  WITH (
    FORMAT      = 'DLIS',
    OBJECTS     = 'COMMENT',
    PARTS       = false,
    PATH_LAYOUT = '{field}/{wellbore}/{run}/{file}',
    KEY         = 'field, wellbore, run'
  );

SELECT file, text AS remark
FROM nordhavet.bronze.recording_remarks
ORDER BY file, remark;
