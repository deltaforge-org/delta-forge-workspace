-- What comes in:  invoice lines, order lines, goods receipts, exchange rates,
--                 the supplier dimension and the calendar
-- What it makes:  nordhavet.gold.invoice_match, a row per invoice line: whether
--                 it can be paid, what it is in kroner, and when it falls due
--
-- The rules are in calc/match_invoices.sql, beside this file. TYPE sql runs
-- that script and stores the result of its one SELECT by the KEYS here. Change
-- a rule there and run the pipeline: rows whose answer changed are updated, and
-- no other row is touched.
--
-- What to look for, day by day:
--   An invoice for goods that have not come yet waits as 'not received'. When
--   the receipt arrives a later day, the same row becomes 'pay'.
--
--   30 March  Fjordstål gives us 45 days and not 30. Its invoices of that day
--             are due after 45, and its earlier ones when they were due before:
--             the script takes the version of the supplier that held on the day
--             of the invoice

PIPELINE match_invoices
  DESCRIPTION 'Three-way match: invoice, order and receipt'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $price_tolerance TYPE NUMBER DEFAULT 0.02
    DESCRIPTION 'How much more than the order''s price is accepted: 0.02 is two percent';

FLOW invoice_match
  TYPE sql
  SOURCE FILE 'calc/match_invoices.sql'
  INTO nordhavet.gold.invoice_match
  KEYS (supplier_no, invoice_no, line_no)
  WITH (DELETES = 'delete');
