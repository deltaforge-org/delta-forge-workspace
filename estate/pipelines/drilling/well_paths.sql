-- What comes in:  the surveys, the slots and the well register
-- What it makes:  nordhavet.gold.well_path, where in the ground each station is,
--                 and nordhavet.gold.closest_approach, how near each well comes
--                 to each of the others
--
-- A survey says which way the hole points at each station, never where it is.
-- calc/well_path.sql works that out with the minimum curvature method, the one
-- the industry agreed on: between two stations the hole is taken for the
-- smoothest arc that points as both of them say.
--
-- Positions are kept as they come out of the calculation. Other pipelines go on
-- from them, and a number rounded twice is another number.
--
-- What to look for, day by day:
--   27 March  NH-24 passes 10.26 m from NH-19, which was plugged in 1997. The
--             plan said 10
--   30 March  a dogleg of 29 degrees in 30 metres. No drill string bends like
--             that: the azimuth at 990 m is wrong, not the hole
--   31 March  gone with the corrected survey
--   1 April   the gyro says 9.26 m

PIPELINE well_paths
  DESCRIPTION 'Where the wells are in the ground, and how near they come to each other'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'drilling', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $side_by_side_m TYPE NUMBER DEFAULT 600
    DESCRIPTION 'Down to this depth the wells go straight down from the platform, and do not count';

FLOW well_path
  TYPE sql
  SOURCE FILE 'calc/well_path.sql'
  INTO nordhavet.gold.well_path
  KEYS (well, station_no)
  WITH (DELETES = 'delete');

FLOW closest_approach
  TYPE sql
  SOURCE FILE 'calc/closest_approach.sql'
  INTO nordhavet.gold.closest_approach
  KEYS (well, other_well)
  WITH (DELETES = 'delete');

-- Where the hole bends more than a drill string can: look at the survey first.
SELECT well, md_m, inclination_deg, azimuth_deg, ROUND(dogleg_deg_30m, 1) AS dogleg_deg_30m
FROM nordhavet.gold.well_path
WHERE dogleg_deg_30m > 6
ORDER BY well, md_m;
