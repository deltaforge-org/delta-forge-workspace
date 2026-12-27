-- What comes in:  landing/operations/allocation/volumes_<yyyyMM>_v<n>.orc, the
--                 month so far, a new version of it every day
-- What it makes:  nordhavet.bronze.production_volumes, every version as it was
--                 sent
--
-- These numbers go to the authorities and the partners, so the layout of the
-- files is agreed. EVOLVE = 'strict' holds a file with other columns until a
-- person has said what the new one means.
--
-- What to look for, day by day:
--   1 April   the allocation system was upgraded and sends a column more,
--             gas_lift_sm3. The file is held; the table keeps version 3.
--             runbook/let_in_a_new_column.sql shows how to let it in

PIPELINE production_volumes
  DESCRIPTION 'Allocated production by well and day, every version'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW production_volumes
  TYPE orc
  SOURCE nh_files PATH 'landing/operations/allocation'
  INTO nordhavet.bronze.production_volumes
  WITH (
    FILE_PATTERN = 'volumes_*.orc',
    EVOLVE       = 'strict'
  );
