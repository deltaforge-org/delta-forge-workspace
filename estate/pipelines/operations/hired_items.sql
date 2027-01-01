-- What comes in:  landing/operations/hire/changes_<yyyyMMdd>.csv, what changed in
--                 the register of hired equipment: a row per change, with what
--                 it was (I a new item, U a changed one, D a deleted one, which
--                 went back to its owner) and when it happened
-- What it makes:  nordhavet.bronze.hire_changes, every change as it was sent,
--                 nordhavet.silver.hired_items, each item as it is now,
--                 nordhavet.gold.hired_items_history, where each item was, from
--                 when and until when, and
--                 nordhavet.gold.hired_items_known, the same with what we
--                 thought before we knew better
--
-- A file of changes is not the whole register: an item that is not in it is not
-- gone. Only a row can say so, and DELETE_WHEN says which rows do. A deleted
-- row brings the item's number and the time, and nothing else.
--
-- Changes do not come in the order they happened. The scanner on the platform
-- keeps what it reads while it has no network and sends it days later.
-- DATASET_COLUMN says that changed_at tells which of an item's changes is the
-- newer, in one file and from one day to the next. An older one never takes the
-- place of a newer one, and never brings back an item that was deleted after it.
--
-- Hire is paid by the day, so the history has to say when an item was moved and
-- not when we were told. changed_at is a time, so the history is dated by it,
-- and a change that comes late gets its place between the others.
--
-- The deck an item stands on pays for it. On Monday evening the weekend of the
-- container was charged to the quay, and on Tuesday the scanner said that it had
-- been on deck 1. The history says deck 1 and nothing of the quay, so nobody can
-- see why the quay has paid. HISTORY = 'bitemporal' keeps both: what holds now,
-- and what we said until Tuesday.
--
-- What to look for, day by day:
--   27 March  three items. The compressor has two changes in the first file: one
--             row in hired_items, two in the history
--   30 March  the lift goes back. Its row is marked (df_deleted_at) and its
--             history ends at 09:00, the time in the file. The container is on
--             deck 3 now, and a cable reel is new
--   31 March  the scanner sends what it read on Saturday. The container was on
--             deck 1 from then until Monday: the history gets a row between the
--             two it has, and hired_items still says deck 3. In
--             hired_items_known the row of the quay is there twice: as we knew
--             it until Tuesday, and as we know it now. The lift was where we
--             knew it to be, two days before it left: nothing changes, and it
--             stays deleted
--   1 April   the lift is hired once more. Its mark is taken off, and its
--             history goes on, with a gap for the time it was away

PIPELINE hired_items
  DESCRIPTION 'Hired equipment: where it is, and where it was'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'silver', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW hire_changes
  TYPE csv
  SOURCE nh_files PATH 'landing/operations/hire'
  INTO nordhavet.bronze.hire_changes
  COLUMNS (
    item_no    STRING,
    day_rate   DECIMAL(10,2),
    changed_at TIMESTAMP
  )
  WITH (FILE_PATTERN = 'changes_*.csv');

-- DELETES is not given, so a deleted item is marked and its row stays, with what
-- was last known of it. The mark is also what an older change is told by when it
-- comes after the delete. With DELETES = 'delete' nothing would be left to tell
-- it by, and the lift would have come back on 31 March.
FLOW hired_items
  TYPE table
  SOURCE nordhavet.bronze.hire_changes
  INTO nordhavet.silver.hired_items
  COLUMNS (
    op                EXCLUDE,       -- DELETE_WHEN reads it all the same
    df_file_path      EXCLUDE,
    df_file_name      EXCLUDE,
    df_file_size      EXCLUDE,
    df_file_modified  EXCLUDE,
    df_dataset        EXCLUDE,
    df_ingestion_time EXCLUDE,
    df_row_number     EXCLUDE
  )
  KEYS (item_no)
  WITH (
    DATASET_COLUMN = 'changed_at',
    DELETE_WHEN    = 'op = ''D'''
  );

-- The same changes with HISTORY. A delete ends the item's current row, which
-- stays as its history.
FLOW hired_items_history
  TYPE table
  SOURCE nordhavet.bronze.hire_changes
  INTO nordhavet.gold.hired_items_history
  COLUMNS (
    op                EXCLUDE,
    df_file_path      EXCLUDE,
    df_file_name      EXCLUDE,
    df_file_size      EXCLUDE,
    df_file_modified  EXCLUDE,
    df_dataset        EXCLUDE,
    df_ingestion_time EXCLUDE,
    df_row_number     EXCLUDE
  )
  KEYS (item_no)
  WITH (
    DATASET_COLUMN = 'changed_at',
    DELETE_WHEN    = 'op = ''D''',
    HISTORY        = 'scd2'
  );

-- The history in two times. The register sends its changes at 18:00, and the day
-- is in the name of the file: that is when we were told. RECORDED_COLUMN names
-- it, so the table comes out the same when it is made again from the changes.
-- Without it the times would be those of our own runs.
FLOW hired_items_known
  TYPE table
  SOURCE nordhavet.bronze.hire_changes
  INTO nordhavet.gold.hired_items_known
  COMMENT 'Where each hired item was, and since when and until when we said so'
  COLUMNS (
    told_at           TIMESTAMP
                      AS CAST(to_date(substr(df_file_name, 9, 8), 'yyyyMMdd') AS TIMESTAMP) + INTERVAL '18 hours'
                      VIRTUAL,
    op                EXCLUDE,
    df_file_path      EXCLUDE,
    df_file_name      EXCLUDE,
    df_file_size      EXCLUDE,
    df_file_modified  EXCLUDE,
    df_dataset        EXCLUDE,
    df_ingestion_time EXCLUDE,
    df_row_number     EXCLUDE
  )
  KEYS (item_no)
  WITH (
    HISTORY              = 'bitemporal',
    DATASET_COLUMN       = 'changed_at',        -- when it happened
    RECORDED_COLUMN      = 'told_at',           -- when we were told
    RECORDED_FROM_COLUMN = 'known_from',
    RECORDED_TO_COLUMN   = 'known_to',
    DELETE_WHEN          = 'op = ''D'''
  );

-- Where was the container on Sunday 29 March, as we knew it on Monday at eight in
-- the evening? On the quay. Ask with 31 March in the last two lines, and it was on
-- deck 1.
--
--   SELECT item_no, location
--   FROM nordhavet.gold.hired_items_known
--   WHERE item_no = 'H-102'
--     AND df_valid_from <= TIMESTAMP '2026-03-29 12:00:00' AND df_valid_to > TIMESTAMP '2026-03-29 12:00:00'
--     AND known_from    <= TIMESTAMP '2026-03-30 20:00:00' AND known_to    > TIMESTAMP '2026-03-30 20:00:00';
