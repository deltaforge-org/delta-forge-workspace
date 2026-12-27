-- What comes in:  landing/subsurface/simulation/<run>/*.SMSPEC and *.UNSMRY,
--                 forecasts from the reservoir simulator, in ECLIPSE summary files
-- What it makes:  nordhavet.bronze.forecasts_vectors, a row per time step with a
--                 column per quantity and well, and
--                 nordhavet.bronze.forecasts_startdat, the day step 0 is
--
-- A summary is two files: one with the names, one with the numbers. The flow
-- takes them as the one thing they are. The numbers alone would mean nothing.
--
-- An ECLIPSE file has many parts, and PARTS names the two that are wanted.
--
-- What to look for, day by day:
--   27 March  the run ISBRE_HM07
--   31 March  ISBRE_HM08, matched to the wells once more. Both stay: a run is
--             never sent again, it is followed by another

PIPELINE forecasts
  DESCRIPTION 'What the reservoir simulator says the wells will make'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'reservoir', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW forecasts
  TYPE subsurface
  SOURCE nh_files PATH 'landing/subsurface/simulation'
  INTO nordhavet.bronze.forecasts
  WITH (
    FORMAT      = 'ECLIPSE',
    PARTS       = 'vectors, startdat',
    PATH_LAYOUT = '{run}/{file}'
  );
