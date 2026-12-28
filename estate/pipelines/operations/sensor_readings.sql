-- What comes in:  landing/operations/gateway/isbre-a/<yyyy>/<MM>/<dd>/readings_<HH>.pb,
--                 a Protobuf file for every six hours, with some 60 readings
-- What it makes:  nordhavet.bronze.sensor_readings, a row per reading
--
-- A Protobuf file does not say what its fields are. schemas/gateway.proto does,
-- and the columns take their types from it: an instant is a TIMESTAMP, an enum
-- its name.
--
-- MODE = 'mirror' keeps the table equal to the folder: when a file is deleted
-- there, its rows go too. That is how a day of a badly calibrated instrument is
-- taken out: delete its files from landing and run this again.
--
-- PARTITIONED BY gives each day a folder of its own in the table. read_on is not
-- in the files: COLUMNS works it out from read_at. A day that is taken out is
-- then a whole folder, and no other day is written again. A gateway with some
-- thousand instruments sends millions of readings a day, and a part should be
-- that large. For a small table, leave the line out. For one that is asked by
-- instrument, use CLUSTER BY, as event_log.sql does.
--
-- What to look for, day by day:
--   30 March  the maker's test bench writes to the same place. PATH_MASK leaves
--             it out
--   31 March  a file was cut when the line to shore broke. It is held; the
--             others are loaded
--   1 April   the file comes whole and is loaded

PIPELINE sensor_readings
  DESCRIPTION 'Pressure, temperature, flow and level from the gateway on Isbre A'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW sensor_readings
  TYPE protobuf
  SOURCE nh_files PATH 'landing/operations/gateway'
  INTO nordhavet.bronze.sensor_readings
  COLUMNS (read_on DATE AS CAST(read_at AS DATE) VIRTUAL)
  PARTITIONED BY (read_on)
  WITH (
    SCHEMA_PATH       = 'schemas/gateway.proto',        -- below the zone's root
    MESSAGE_NAME      = 'nordhavet.gateway.Batch',
    PATH_MASK         = '.*/gateway/isbre-[a-z]/.*',
    MODE              = 'mirror',
    FILE_DATE         = 'path',                         -- the day is in the folders
    FILE_DATE_PATTERN = '/(?<year>\d{4})/(?<month>\d{2})/(?<day>\d{2})/',
    FROM              = '2026-03-01',                   -- when the gateway was put in service
    PROTO_FLATTEN_CONFIG = '{
      "explode_paths": ["readings"],
      "include_paths": ["gateway", "readings.tag", "readings.at", "readings.value", "readings.unit", "readings.quality"],
      "column_mappings": {
        "readings.tag": "tag",
        "readings.at": "read_at",
        "readings.value": "value",
        "readings.unit": "unit",
        "readings.quality": "quality"
      }
    }'
  );
