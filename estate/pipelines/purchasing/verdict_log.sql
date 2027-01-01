-- What comes in:  nordhavet.gold.invoice_match, which holds what is true now
-- What it makes:  nordhavet.gold.verdict_log, every verdict an invoice line has
--                 had, for whoever asks why a bill was paid late
--
-- MODE = 'append' adds each row that is new or changed in the source and never
-- touches the ones that are there. It is right for a log and wrong for a copy:
-- a line whose verdict changed is here twice, which is the point.
--
-- When the auditor has been here the log is emptied with DELETE FROM and begins
-- anew. WHEN_EMPTIED = 'keep' lets the flow go on from there. Without it the next
-- run would read the whole of invoice_match again and put every line back.

PIPELINE verdict_log
  DESCRIPTION 'Every verdict an invoice line has had'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'log', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW verdict_log
  TYPE table
  SOURCE nordhavet.gold.invoice_match
  INTO nordhavet.gold.verdict_log
  COLUMNS (
    df_inserted_at EXCLUDE,
    df_updated_at EXCLUDE
  )
  WITH (
    MODE         = 'append',
    WHEN_EMPTIED = 'keep'
  );
