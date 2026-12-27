-- What comes in:  landing/drilling/surveys/<well>/*.xml, directional surveys in
--                 WITSML from the drilling contractor
-- What it makes:  nordhavet.bronze.surveys, a row per station: how deep along
--                 the hole, how far from straight down, and which way
--
-- A WITSML document holds objects inside objects. OBJECT names the one that is
-- wanted, here the stations of a trajectory, and each row also has what the
-- trajectory above it says: who measured, with what, and what north is meant.
--
-- KEY says that a well has one survey. While drilling goes on the contractor
-- sends the whole of it again every day, under the same name, and once the well
-- is finished a better one under another name. Either way the newest stands.
--
-- What to look for, day by day:
--   27 March  three finished wells, and NH-24 down to 1,080 m
--   30 March  NH-24 is deeper. One azimuth was typed in with two digits swapped
--   31 March  and corrected
--   1 April   NH-24 is finished, and measured again with a gyro

PIPELINE surveys
  DESCRIPTION 'Where each hole goes, as measured'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'drilling', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW surveys
  TYPE subsurface
  SOURCE nh_files PATH 'landing/drilling/surveys'
  INTO nordhavet.bronze.surveys
  WITH (
    FORMAT      = 'WITSML',
    OBJECT      = 'trajectory/trajectoryStation',
    PARTS       = false,            -- the stations, and no table per other object
    PATH_LAYOUT = '{well}/{file}',
    KEY         = 'well'
  );
