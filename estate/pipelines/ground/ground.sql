-- What comes in:  landing/subsurface/ground/<campaign>/*.ags, investigations of
--                 the seabed where a floating turbine is to be anchored, in AGS4
-- What it makes:  nordhavet.qc.ground_findings, what each quality rule came to,
--                 nordhavet.bronze.ground_geol, the layers under each place, and
--                 nordhavet.bronze.ground_scpt, the readings of the cone that was
--                 pushed down there
--
-- An AGS4 file is many tables in one: the places, the layers, the tests. PARTS
-- names the groups that are wanted, and each becomes a table of its own.
--
-- The contractor sends an investigation in issues, each with all of the last one
-- in it. KEY says that a campaign has one, so the newest good issue stands.
--
-- What to look for, day by day:
--   27 March  the first issue, two places
--   30 March  the second has a place more, A3, with its cone resistance in kPa
--             under a heading that says MPa: a thousand times too strong. Held,
--             and the first issue still stands
--   1 April   the third is right

PIPELINE ground
  DESCRIPTION 'Ground investigations: checked, then loaded'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'ground', 'bronze', 'quality'
  LIFECYCLE DEVELOPMENT;

FLOW ground_check
  TYPE qc
  SOURCE nh_files PATH 'landing/subsurface/ground'
  INTO nordhavet.qc.ground
  WITH (
    FORMAT      = 'AGS4',
    PATH_LAYOUT = '{campaign}/{file}',
    RULES       = 'rules/ground.yaml'
  );

FLOW ground
  TYPE subsurface
  SOURCE nh_files PATH 'landing/subsurface/ground'
  INTO nordhavet.bronze.ground
  CHECKED BY nordhavet.qc.ground HOLD AT 'errors'
  WITH (
    FORMAT      = 'AGS4',
    PARTS       = 'geol, scpt',
    PATH_LAYOUT = '{campaign}/{file}',
    KEY         = 'campaign'
  );
