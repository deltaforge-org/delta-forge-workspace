-- What comes in:  landing/operations/maintenance/workorders_<yyyyMMdd>.avro, the
--                 work orders of the last ten years, all of them every day
-- What it makes:  nordhavet.silver.work_orders, a row per work order, which is
--                 marked when the order is gone and never taken out
--
-- An order can be gone in three ways, and each is treated as what it is:
--   it was deleted      it is not in the file; DELETES = 'mark' sets df_deleted_at
--   it was cancelled    it is in the file and says so. DELETE_SOURCE_FILTER
--                       counts only the others as there, so it is marked too
--   it was archived     orders older than ten years leave the export. They did
--                       not go away: DELETE_WINDOW looks at the last 120 months
--                       only
--
-- exported_at differs in every row every day. CHANGE_IGNORE keeps it from making
-- each of them a changed row.
--
-- What to look for, day by day:
--   30 March  WO-15-0007 is no longer sent, and is not marked: it is from 2015
--   31 March  WO-26-0040 is cancelled, and marked
--   1 April   WO-26-0043 was made by mistake and deleted, and marked

PIPELINE work_orders
  DESCRIPTION 'Work orders from the maintenance system'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW work_orders
  TYPE avro
  SOURCE nh_files PATH 'landing/operations/maintenance'
  INTO nordhavet.silver.work_orders
  KEYS (work_order_no)
  WITH (
    FILE_PATTERN         = 'workorders_*.avro',
    CHANGE_IGNORE        = 'exported_at',
    DELETES              = 'mark',
    DELETE_SOURCE_FILTER = 'status <> ''CANCELLED''',
    DELETE_TARGET_FILTER = 'status <> ''DONE''',       -- what is done is history
    DELETE_DATE_COLUMN   = 'created_on',
    DELETE_WINDOW        = 120,
    DELETE_LIMIT         = 50,                         -- few are open, so one is a large share
    SYSTEM_COLUMNS       = 'inserted, updated, deleted, status',
    IDENTITY_COLUMN      = 'work_order_id'
  );
