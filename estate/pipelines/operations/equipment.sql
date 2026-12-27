-- What comes in:  landing/operations/equipment/equipment.csv, the whole register
--                 of the platform's equipment, under the same name every time
-- What it makes:  nordhavet.gold.dim_equipment, a row per tag
--
-- The register writes a quote inside a value as \", so 6" discharge comes as
-- "6\" discharge". ESCAPE says so.
--
-- What to look for, day by day:
--   30 March  the export was cut in the middle of a value. A CSV file has no
--             end mark, but this one ends inside a quoted value, and that is
--             enough to hold it (REQUIRE_CLOSED_QUOTES)
--   31 March  a pump is new, a compressor was rebuilt, a valve was taken down
--   1 April   nothing was sent, and nothing is read

PIPELINE equipment
  DESCRIPTION 'The equipment on Isbre A, by tag'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'dimension', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW equipment
  TYPE csv
  SOURCE nh_files PATH 'landing/operations/equipment'
  INTO nordhavet.gold.dim_equipment
  COLUMNS (
    tag       STRING,
    installed DATE FORMAT 'yyyy-MM-dd'
  )
  KEYS (tag)
  SURROGATE KEY equipment_sk FROM nordhavet.keys.equipment ON (tag)
  WITH (
    ESCAPE                = '\',
    REQUIRE_CLOSED_QUOTES = true,
    DELETES               = 'delete',
    HASH_KEY              = '*',            -- a digest of the whole row, for programs that compare
    HASH_KEY_TYPE         = 'sha2_512'
  );
