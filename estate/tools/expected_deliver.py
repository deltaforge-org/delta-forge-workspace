"""What the files that go out must hold: the same rows as the tables they are
made of, worked out by the same models, in the files they must be in."""

import datetime as dt

from expected_operations import fact_production, hired_items
from expected_wells import logs
from reading import DAYS


def folders(*from_the_end):
    """The parts of a file's path, counted from its end, as SQL: a path is
    written with \\ on Windows and with / elsewhere."""
    path = r"replace(df_file_path, '\', '/')"
    return " || '/' || ".join(f"split_part({path}, '/', -{at})" for at in from_the_end)


def sent_payments(invoice_match):
    """Every line that can be paid, in the folder of the month it falls due."""

    def rows(day):
        for row in invoice_match(day):
            if row["verdict"] == "pay":
                kept = ("supplier_no", "invoice_no", "line_no", "invoice_date", "due_date", "currency", "amount", "amount_nok")
                yield {"month": f"{row['due_date']:%Y/%m}", **{name: row[name] for name in kept}}

    return rows


def sent_production(day):
    """Production of March, in the file of its seven days."""
    first, last = dt.date(2026, 3, 1), dt.date(2026, 3, 31)
    for row in fact_production(day):
        of = row["production_day"]
        if first <= of <= last:
            start = first + dt.timedelta(days=(of - first).days // 7 * 7)
            end = min(start + dt.timedelta(days=6), last)
            kept = ("well_no", "production_day", "oil_sm3", "gas_sm3", "water_sm3", "hours_on")
            yield {"file_name": f"production_{start}-{end}.csv", **{name: row[name] for name in kept}}


def sent_hired_items(day):
    """What the base was told of the hired items until a day: every evening what
    the items on hire differ in from the evening before. One that went back is
    told with what was last said of it."""
    told = {}
    for evening in (each for each in DAYS if each <= day):
        now = {row["item_no"]: row for row in hired_items(evening) if not row.pop("is_gone")}
        for number, row in now.items():
            if told.get(number) != row:
                yield {**row, "change": "update" if number in told else "insert"}
        for number, row in told.items():
            if number not in now:
                yield {**row, "change": "delete"}
        told = now


def sent_curves(day):
    for row in logs(day):
        yield {name: row[name] for name in ("wellbore", "run", "dept", "gr", "rhob", "nphi")}


# Reads the files back, each time all that is there now.
READ_BACK = """
-- The files that were sent, read back as their receivers would.
FLOW sent_payments
  TYPE csv
  SOURCE nh_files PATH 'sent/bank'
  INTO nordhavet.qc.sent_payments
  COLUMNS (
    line_no      INT,
    invoice_date TIMESTAMP FORMAT 'MM/dd/yyyy HH:mm:ss',
    due_date     TIMESTAMP FORMAT 'MM/dd/yyyy HH:mm:ss',
    amount       DECIMAL(18,2),
    amount_nok   DECIMAL(18,2)
  )
  WITH (
    MODE         = 'mirror',
    RECURSIVE    = true,
    FILE_PATTERN = 'payments_*.csv',
    DELIMITER    = ';'
  );

FLOW sent_production
  TYPE csv
  SOURCE nh_files PATH 'sent/authorities'
  INTO nordhavet.qc.sent_production
  COLUMNS (
    production_day DATE,
    oil_sm3        DECIMAL(12,2),
    gas_sm3        DECIMAL(14,2),
    water_sm3      DECIMAL(12,2),
    hours_on       DECIMAL(4,1)
  )
  WITH (MODE = 'mirror', FILE_PATTERN = 'production_*.csv');

-- Every file of changes there is, each read once.
FLOW sent_hired_items
  TYPE csv
  SOURCE nh_files PATH 'sent/base'
  INTO nordhavet.qc.sent_hired_items
  COLUMNS (
    day_rate   DECIMAL(10,2),
    changed_at TIMESTAMP
  )
  WITH (FILE_PATTERN = 'hired_items_*.csv');

FLOW sent_curves
  TYPE parquet
  SOURCE nh_files PATH 'sent/osdu/logs'
  INTO nordhavet.qc.sent_curves
  WITH (MODE = 'mirror', RECURSIVE = true, FILE_PATTERN = 'chunk_*.parquet');
"""
