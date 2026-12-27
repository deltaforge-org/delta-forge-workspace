-- What comes in:  landing/subsurface/maps/<horizon>/*.zmap, depth maps from the
--                 interpretation, as ZMAP+ grids
-- What it makes:  nordhavet.bronze.depth_maps, a row per grid node: where it is
--                 and how deep below the sea the horizon lies there
--
-- A grid file writes its numbers one after another and says at the top how to
-- lay them out. The table has them laid out: x, y and value. KEY says that a
-- horizon has one map, and a new interpretation takes the place of the last.
--
-- What to look for, day by day:
--   27 March  the maps of 2025
--   31 March  new ones. NH-24 found the reservoir deeper in the west than was
--             believed

PIPELINE maps
  DESCRIPTION 'Depth maps of the top and the base of the reservoir'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'reservoir', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW depth_maps
  TYPE subsurface
  SOURCE nh_files PATH 'landing/subsurface/maps'
  INTO nordhavet.bronze.depth_maps
  WITH (
    FORMAT          = 'ZMAP',
    PARTS           = false,
    BLANK_UNDEFINED = true,         -- a node outside the map is 1.0E+30: read it as NULL
    PATH_LAYOUT     = '{horizon}/{file}',
    KEY             = 'horizon'
  );
