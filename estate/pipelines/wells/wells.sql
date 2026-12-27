-- What comes in:  rules/masters/wells.csv, the well register
-- What it makes:  nordhavet.gold.dim_well, a row per well
--
-- The register is kept in Git beside the quality rules, which hold every log to
-- it. This loads the same file, so the rules and the reports cannot disagree.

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
  COLUMNS (
    uwi    STRING,
    kb_m   DECIMAL(6,2),
    td_m   DECIMAL(8,2)
  )
  KEYS (uwi)
  SURROGATE KEY well_sk FROM nordhavet.keys.well ON (uwi)
  WITH (
    FILE_PATTERN = 'wells.csv',
    RECURSIVE    = false,
    DELETES      = 'delete'
  );
