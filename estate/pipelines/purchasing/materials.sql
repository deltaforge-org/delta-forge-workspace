-- What comes in:  landing/erp/materials/catalogue_<yyyyMMdd>.zip, the whole
--                 catalogue as XML, sent when something in it has changed
-- What it makes:  nordhavet.silver.materials, a row per material
--
-- Two flows, one after the other: the first writes out what the archives hold,
-- each in a folder of its name; the second loads what it finds there.
--
-- What to look for, day by day:
--   27 March  16 materials
--   31 March  one description is made clearer (updated), one material is new
--             (inserted), and one is no longer in the catalogue. It is marked,
--             not taken out: old orders still name it

PIPELINE materials
  DESCRIPTION 'The material catalogue, unpacked and kept by its number'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW unpack_catalogue
  TYPE copy
  SOURCE nh_files PATH 'landing/erp/materials'
  INTO nh_files PATH 'landing/unpacked/materials'
  WITH (OPERATION = 'unzip', FILE_PATTERN = 'catalogue_*.zip');

FLOW materials
  TYPE xml
  SOURCE nh_files PATH 'landing/unpacked/materials'
  INTO nordhavet.silver.materials
  COLUMNS (
    material_no STRING AS no VIRTUAL,
    no          EXCLUDE,
    un_number   STRING AS hazard_un VIRTUAL,        -- 1230 is a code, not a number
    hazard_un   EXCLUDE,
    is_hazard   BOOLEAN AS hazard_un IS NOT NULL VIRTUAL
  )
  KEYS (material_no)
  WITH (
    FILE_PATTERN = '*.xml',
    RECURSIVE    = true,
    -- A row per <material>. Its attributes are written with @, and get plain names.
    XML_FLATTEN_CONFIG = '{
      "row_xpath": "//material",
      "row_relative_paths": true,
      "attribute_prefix": "",
      "include_paths": ["/@no", "/@unit", "/description", "/group", "/hazard/@un"]
    }',
    IDENTITY_COLUMN = 'material_id',               -- a number of the row's own
    SYSTEM_COLUMNS  = 'inserted, updated, deleted, status',
    DELETES         = 'mark',                      -- sets df_deleted_at
    DELETE_LIMIT    = 25
  );
