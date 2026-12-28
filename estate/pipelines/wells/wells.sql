-- What comes in:  rules/masters/wells.csv, the well register, and
--                 rules/masters/slots.csv, where on the seabed each well starts
-- What it makes:  nordhavet.gold.dim_well, a row per well, and
--                 nordhavet.gold.slots, a row per place a hole starts from
--
-- The register is kept in Git beside the quality rules, which hold every log to
-- it. This loads the same file, so the rules and the reports cannot disagree.
--
-- The slots know more wells than the register: NH-19 was plugged long ago, and
-- NH-24 is still being drilled. Neither has logs or produces, but both are holes
-- in the ground, and the next one has to miss them.
--
-- The first flow says what its table is as well: what a row and a column hold,
-- for whoever finds it in the catalog, which columns must have a value, and how
-- long the register can still be read as it was. A row without a number or a
-- name keeps the file out, and the table stays as it is.

PIPELINE wells
  DESCRIPTION 'The well register as a dimension'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'wells', 'dimension', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW wells
  TYPE csv
  SOURCE nh_files PATH 'rules/masters'
  INTO nordhavet.gold.dim_well
  COMMENT 'The wells of the register, one row each'
  COLUMNS (
    uwi       STRING NOT NULL COMMENT 'The number the authorities give a well',
    well_name NOT NULL COMMENT 'As the logs and the surveys write it',
    kb_m      DECIMAL(6,2) COMMENT 'Metres from sea level up to the kelly bushing, which depths are measured from',
    td_m      DECIMAL(8,2) COMMENT 'Metres along the hole to where it ends'
  )
  KEYS (uwi)
  SURROGATE KEY well_sk FROM nordhavet.keys.well ON (uwi)
  TBLPROPERTIES (
    'delta.logRetentionDuration'         = 'interval 365 days',
    'delta.deletedFileRetentionDuration' = 'interval 365 days'
  )
  WITH (
    FILE_PATTERN = 'wells.csv',
    RECURSIVE    = false,
    DELETES      = 'delete'
  );

-- Metres in the national grid (ETRS89, UTM zone 31). A well without a slot was
-- drilled from a rig, before the platform came.
FLOW slots
  TYPE csv
  SOURCE nh_files PATH 'rules/masters'
  INTO nordhavet.gold.slots
  COLUMNS (
    well    STRING,
    slot    STRING,
    east_m  DECIMAL(10,2),
    north_m DECIMAL(10,2)
  )
  KEYS (well)
  WITH (
    FILE_PATTERN = 'slots.csv',
    RECURSIVE    = false,
    DELETES      = 'delete'
  );
