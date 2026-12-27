-- What comes in:  the logs, the paths of the wells and where the tools were stuck
-- What it makes:  nordhavet.gold.net_sand, a row per log: how much of the rock it
--                 went through is sand that can hold oil, and how porous that is
--
-- The arithmetic of a petrophysicist, in calc/net_sand.sql: gamma ray says how
-- much shale there is, density how much of the rock is pores. A well that slants
-- goes through more metres of a layer than the layer is thick, so each depth
-- counts for the metres down it stands for, which the path of the well says.
--
-- The limits are parameters. Ask what another limit would give, and nothing is
-- changed but the answer:
--   deltaforge-cli pipeline run net_sand --workspace <your workspace> --param most_shale=0.3 --wait
--
-- What to look for, day by day:
--   27 March  NH-21, one log
--   30 March  three logs. The stretch where the tools were stuck is left out
--   1 April   NH-21's first log has a higher density in its final version: fewer
--             pores, and less of the rock counts as sand

PIPELINE net_sand
  DESCRIPTION 'Sand and pores in the wells, from the logs'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'wells', 'reservoir', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $clean_gamma TYPE NUMBER DEFAULT 25
    DESCRIPTION 'The gamma ray of clean sand, in GAPI'
  PARAMETER $shale_gamma TYPE NUMBER DEFAULT 120
    DESCRIPTION 'The gamma ray of shale, in GAPI'
  PARAMETER $most_shale TYPE NUMBER DEFAULT 0.40
    DESCRIPTION 'Rock with a larger share of shale does not count as sand'
  PARAMETER $least_porosity TYPE NUMBER DEFAULT 0.12
    DESCRIPTION 'Rock with a smaller share of pores does not count as sand'
  PARAMETER $depth_step_m TYPE NUMBER DEFAULT 0.5
    DESCRIPTION 'How far apart the readings of a log are';

FLOW net_sand
  TYPE sql
  SOURCE FILE 'calc/net_sand.sql'
  INTO nordhavet.gold.net_sand
  KEYS (field, wellbore, run)
  WITH (DELETES = 'delete');
