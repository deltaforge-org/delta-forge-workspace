-- What comes in:  order lines, invoice lines and exchange rates
-- What it makes:  nordhavet.gold.open_commitments, what each project has
--                 ordered and not been invoiced for yet, in kroner
--
-- The result takes the table's place in every run, in one commit. A small
-- summary that is worked out whole needs nothing more. A flow without KEYS does
-- that by itself; MODE = 'replace' only says it aloud.

PIPELINE open_commitments
  DESCRIPTION 'Ordered and not yet invoiced, by project'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'finance', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW open_commitments
  TYPE sql
  SOURCE (
    CREATE TEMP TABLE nordhavet.gold.invoiced AS
    SELECT i.order_no, l.line_no, SUM(l.quantity) AS quantity
    FROM nordhavet.silver.invoice_lines l
    JOIN nordhavet.silver.invoices i
      ON i.supplier_no = l.supplier_no AND i.invoice_no = l.invoice_no
    GROUP BY i.order_no, l.line_no;

    -- One rate per currency: the newest.
    CREATE TEMP TABLE nordhavet.gold.newest_rate AS
    SELECT currency, nok_per_unit
    FROM (
      SELECT currency, nok_per_unit, ROW_NUMBER() OVER (PARTITION BY currency ORDER BY rate_date DESC) AS nth
      FROM nordhavet.silver.exchange_rates
    ) r
    WHERE nth = 1;

    SELECT
      o.project,
      COUNT(*) AS open_lines,
      CAST(SUM((o.quantity - COALESCE(i.quantity, 0)) * o.unit_price * COALESCE(r.nok_per_unit, 1)) AS DECIMAL(18,2)) AS open_nok
    FROM nordhavet.bronze.order_lines o
    LEFT JOIN nordhavet.gold.invoiced i ON i.order_no = o.order_no AND i.line_no = o.line_no
    LEFT JOIN nordhavet.gold.newest_rate r ON r.currency = o.currency
    WHERE o.quantity > COALESCE(i.quantity, 0)
    GROUP BY o.project
  )
  INTO nordhavet.gold.open_commitments
  WITH (MODE = 'replace');
