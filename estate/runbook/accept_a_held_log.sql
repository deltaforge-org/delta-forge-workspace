-- The log of NH-24 is held: the well is not in the register.
--
-- There are two ways on. The right one is to add the well to
-- rules/masters/wells.csv: the rules changed, so the file is judged again and
-- loaded by the next run.
--
-- When the drillers need the log tonight, a person can let this one file in.
-- ACCEPT names it by its path below PATH. Its finding stays, and so does the
-- rule. Only these bytes are let in: another version of the file is judged as
-- every other.

FLOW logs
  TYPE subsurface
  SOURCE nh_files PATH 'landing/wells/logs'
  INTO nordhavet.bronze.logs
  CHECKED BY nordhavet.qc.logs HOLD AT 'errors'
  WITH (
    FORMAT          = 'LAS',
    PARTS           = true,
    BLANK_UNDEFINED = true,
    PATH_LAYOUT     = '{field}/{wellbore}/{run}/{file}',
    KEY             = 'field, wellbore, run',
    ACCEPT          = 'ISBRE/NH-24/run1/NH-24_r1.las'
  );
