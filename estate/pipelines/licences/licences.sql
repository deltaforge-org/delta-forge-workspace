-- What comes in:  landing/subsurface/licences/<region>/licences_*.zip, the map of
--                 the licensing authority: a shapefile, zipped as it is published
-- What it makes:  nordhavet.bronze.licences, a row per licence with its area as a
--                 geometry, and nordhavet.bronze.licences_vertices, the corners
--                 of it
--
-- A shapefile is at least three files that belong together. The archive keeps
-- them so, and the flow reads it without unpacking it first.
--
-- KEY says that a region has one map. The newest stands whole, so a licence that
-- is given back is gone from the table as it is from the map.
--
-- What to look for, day by day:
--   27 March  four licences
--   1 April   PL 0977 has run out and is off the map. PL 1190 is extended

PIPELINE licences
  DESCRIPTION 'Who may drill where, as the authority publishes it'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'licences', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW licences
  TYPE subsurface
  SOURCE nh_files PATH 'landing/subsurface/licences'
  INTO nordhavet.bronze.licences
  WITH (
    FORMAT      = 'SHAPEFILE',
    PARTS       = 'features, vertices',
    PATH_LAYOUT = '{region}/{file}',
    KEY         = 'region'
  );
