-- What comes in:  nordhavet.silver.hired_items, each hired item as it is now
-- What it makes:  sent/base/hired_items_<time of the run>.csv, what is new, what
--                 changed and what went back since the file before it, for the
--                 supply base on land, which keeps a register of its own
--
-- The other exports write all they are asked for in every run. This one sends the
-- changes: REFRESH = 'changed'. Its first run writes every item. A later one
-- compares the table with the version of it that was sent last, and an evening
-- on which nothing changed makes no file.
--
-- CHANGE_COLUMN tells the base what to do with a row: insert, update or delete.
-- KEYS is what it finds the item by.
--
-- An item that went back keeps its row in hired_items, with a mark. SOURCE_FILTER
-- leaves the marked rows out, so for the base the item is deleted. The row that
-- says so has what the base was last told of the item.
--
-- Only what is sent can change. The times we loaded a row are left out, so a row
-- that was loaded again and says the same is not sent again.
--
-- The base takes the files in the order of their names, which is the order they
-- were made in, and takes them away when it has read them. The next run does not
-- look at what lies there: how far the table was sent is kept in the catalog.
--
-- What to look for, day by day:
--   27 March  the first file: three items, all of them insert
--   30 March  the container was moved (update), the lift went back (delete) and
--             a cable reel is new (insert)
--   31 March  no file. What the scanner sends is older than what we know
--   1 April   the lift is hired once more, which is an insert to the base

PIPELINE hired_items_to_base
  DESCRIPTION 'What changed in the hired equipment, for the register of the supply base'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'deliver'
  LIFECYCLE DEVELOPMENT;

FLOW hired_items_changes
  TYPE export
  SOURCE nordhavet.silver.hired_items
  INTO nh_files PATH 'sent/base'
  COLUMNS (
    df_deleted_at  EXCLUDE,       -- SOURCE_FILTER reads it all the same
    df_inserted_at EXCLUDE,
    df_updated_at  EXCLUDE
  )
  KEYS (item_no)
  WITH (
    FORMAT        = 'csv',
    FILE_NAME     = 'hired_items',
    SOURCE_FILTER = 'df_deleted_at IS NULL',
    REFRESH       = 'changed',
    CHANGE_COLUMN = 'change'
  );
