-- What comes in:  the stock moves of the maintenance system, from its PostgreSQL
-- What it makes:  nordhavet.bronze.stock_moves, a row per move
--
-- Run 1_maintenance_system.sql first: it says which database this needs.
--
-- A move is corrected now and then, and one that was booked by mistake is
-- deleted. No column says when that happened, and the table grows for years, so
-- comparing it whole every time would be a burden to the system. The database
-- knows what changed, and SOURCE_CHANGES = 'tracked' asks it: a run reads the
-- moves that changed since the run before and takes out the ones that were
-- deleted.
--
-- Try it: change one move in PostgreSQL, delete another, and run this again.
--
-- PostgreSQL keeps its log until this flow has read it. When you no longer use
-- the pipeline, drop the slot, or the disk of that server fills up:
--   SELECT pg_drop_replication_slot('nh_stock_moves');

PIPELINE stock_moves
  DESCRIPTION 'Stock moves of the maintenance system, by what its database keeps of the changes'
  TAGS 'operations', 'bronze', 'database'
  LIFECYCLE DEVELOPMENT;

FLOW stock_moves
  TYPE table
  SOURCE nordhavet.bronze.stock_moves_source
  INTO nordhavet.bronze.stock_moves
  KEYS (move_id)
  WITH (
    SOURCE_CHANGES   = 'tracked',
    REPLICATION_SLOT = 'nh_stock_moves',  -- made for this flow alone
    DELETES          = 'delete'
  );
