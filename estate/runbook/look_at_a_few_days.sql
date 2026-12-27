-- The process engineers want the readings of one weekend, to work with.
--
-- The same files, into a table of its own. FROM and TO go by the day in the
-- folders, both included. Drop the table when they are done.

FLOW readings_of_a_weekend
  TYPE protobuf
  SOURCE nh_files PATH 'landing/operations/gateway'
  INTO nordhavet.silver.readings_of_a_weekend
  WITH (
    SCHEMA_PATH          = 'schemas/gateway.proto',
    MESSAGE_NAME         = 'nordhavet.gateway.Batch',
    PATH_MASK            = '.*/gateway/isbre-[a-z]/.*',
    FILE_DATE            = 'path',
    FILE_DATE_PATTERN    = '/(?<year>\d{4})/(?<month>\d{2})/(?<day>\d{2})/',
    FROM                 = '2026-03-28',
    TO                   = '2026-03-29',
    PROTO_FLATTEN_CONFIG = '{"explode_paths": ["readings"]}'
  );
