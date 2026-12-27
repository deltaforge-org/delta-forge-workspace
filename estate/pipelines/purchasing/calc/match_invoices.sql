-- The three-way match of match_invoices.sql: may this invoice line be paid?
--
--   verdict         when
--   no order        the order number is not in the ERP
--   price           the price is more than $price_tolerance above the order's
--   not received    more has been invoiced than has come in at the quay
--   pay             none of these

-- What has come in of each order line.
CREATE TEMP TABLE nordhavet.gold.received AS
SELECT order_no, line_no, SUM(quantity) AS quantity
FROM nordhavet.silver.goods_receipts
WHERE passed
GROUP BY order_no, line_no;

-- Each invoice line beside its order line and its receipts. An order line may
-- be invoiced in parts, so what counts is all that was invoiced up to and with
-- this invoice.
CREATE TEMP TABLE nordhavet.gold.compared AS
SELECT
  l.supplier_no,
  l.invoice_no,
  l.line_no,
  i.order_no,
  i.invoice_date,
  i.currency,
  l.material_no,
  l.quantity,
  l.unit_price,
  l.amount,
  o.quantity              AS ordered_quantity,
  o.unit_price            AS order_price,
  COALESCE(r.quantity, 0) AS received_quantity,
  SUM(l.quantity) OVER (
    PARTITION BY i.order_no, l.line_no
    ORDER BY i.invoice_date, l.invoice_no
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  )                       AS invoiced_quantity,
  CAST('pay' AS STRING)   AS verdict
FROM nordhavet.silver.invoice_lines l
JOIN nordhavet.silver.invoices i
  ON i.supplier_no = l.supplier_no AND i.invoice_no = l.invoice_no
LEFT JOIN nordhavet.bronze.order_lines o
  ON o.order_no = i.order_no AND o.line_no = l.line_no
LEFT JOIN nordhavet.gold.received r
  ON r.order_no = i.order_no AND r.line_no = l.line_no;

-- The rules, the weakest first: a later one has the last word.
UPDATE nordhavet.gold.compared SET verdict = 'not received'
WHERE invoiced_quantity > received_quantity;

UPDATE nordhavet.gold.compared SET verdict = 'price'
WHERE unit_price > order_price * (1 + $price_tolerance);

UPDATE nordhavet.gold.compared SET verdict = 'no order'
WHERE ordered_quantity IS NULL;

-- The rate on the invoice's day, or on the last day before it that has one:
-- there is none on a holiday.
CREATE TEMP TABLE nordhavet.gold.rate_of_day AS
SELECT currency, invoice_date, nok_per_unit
FROM (
  SELECT
    d.currency, d.invoice_date, e.nok_per_unit,
    ROW_NUMBER() OVER (PARTITION BY d.currency, d.invoice_date ORDER BY e.rate_date DESC) AS nth
  FROM (SELECT DISTINCT currency, invoice_date FROM nordhavet.gold.compared) d
  JOIN nordhavet.silver.exchange_rates e
    ON e.currency = d.currency AND e.rate_date <= d.invoice_date
) r
WHERE nth = 1;

-- The payment days of each invoice: those that were agreed on its day. The
-- dimension has every version of a supplier, and new terms do not move the due
-- day of an old invoice. A supplier who left the register is still paid.
CREATE TEMP TABLE nordhavet.gold.terms AS
SELECT supplier_no, invoice_no, invoice_date, payment_days
FROM (
  SELECT
    i.supplier_no, i.invoice_no, i.invoice_date, s.payment_days,
    ROW_NUMBER() OVER (
      PARTITION BY i.supplier_no, i.invoice_no
      ORDER BY s.terms_since DESC, s.df_valid_from DESC
    ) AS nth
  FROM (SELECT DISTINCT supplier_no, invoice_no, invoice_date FROM nordhavet.gold.compared) i
  JOIN nordhavet.gold.dim_supplier s
    ON s.supplier_no = i.supplier_no AND s.terms_since <= i.invoice_date
) v
WHERE nth = 1;

-- Due after that many days; a due day that is a weekend or a holiday becomes
-- the next working day.
CREATE TEMP TABLE nordhavet.gold.due_days AS
SELECT t.supplier_no, t.invoice_no, MIN(d.date) AS due_date
FROM (
  SELECT supplier_no, invoice_no, date_add(invoice_date, payment_days) AS falls_due
  FROM nordhavet.gold.terms
) t
JOIN nordhavet.gold.dim_date d
  ON d.date >= t.falls_due AND d.is_working_day
GROUP BY t.supplier_no, t.invoice_no;

-- Every invoice in another currency has a rate, or its amount in kroner would
-- be missing without a word.
ASSERT ERROR VALUE missing = 0
SELECT COUNT(*) AS missing
FROM nordhavet.gold.compared c
LEFT JOIN nordhavet.gold.rate_of_day r
  ON r.currency = c.currency AND r.invoice_date = c.invoice_date
WHERE c.currency <> 'NOK' AND r.nok_per_unit IS NULL;

-- The result: the one SELECT. The flow stores it.
SELECT
  c.supplier_no,
  c.invoice_no,
  c.line_no,
  c.order_no,
  c.invoice_date,
  u.due_date,
  c.material_no,
  c.quantity,
  c.ordered_quantity,
  c.received_quantity,
  c.unit_price,
  c.order_price,
  c.currency,
  c.amount,
  CAST(c.amount * COALESCE(r.nok_per_unit, 1) AS DECIMAL(18,2)) AS amount_nok,
  c.verdict
FROM nordhavet.gold.compared c
LEFT JOIN nordhavet.gold.rate_of_day r
  ON r.currency = c.currency AND r.invoice_date = c.invoice_date
LEFT JOIN nordhavet.gold.due_days u
  ON u.supplier_no = c.supplier_no AND u.invoice_no = c.invoice_no;

-- After the rows are stored: every invoice line has one answer.
ASSERT ERROR VALUE wrong = 0
SELECT COUNT(*) AS wrong
FROM nordhavet.gold.invoice_match
WHERE verdict NOT IN ('pay', 'price', 'not received', 'no order');

OPTIMIZE nordhavet.gold.invoice_match;
