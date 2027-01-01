#!/usr/bin/env python3
"""Work out what the tables of the estate must hold, without DeltaForge.

It reads the files in ../deliveries, day by day, with Python and the libraries
of the formats, and applies the rules the pipelines describe. For every table it checks it writes

    ../expected/<table>.csv    each row the table must have, on each day
    ../checks/<subject>.sql    the pipeline that holds the table to them

A second program that reaches the same rows from the same files is the proof
that the pipelines are right. Neither knows the other: when they differ, find
out by hand which of them is wrong. Never copy a value from a table to here.

    python expected.py
"""

import csv
import datetime as dt
import io
import json
import re
import xml.etree.ElementTree as ET
import zipfile
from decimal import Decimal

import expected_deliver as deliver
import expected_operations as operations
import expected_people as people
import expected_subsurface as subsurface
import expected_wells as wells
from reading import DAYS, ESTATE, money, versions


# --------------------------------------------------------------------------
# Purchasing
# --------------------------------------------------------------------------


def norwegian(text):
    """1.234,50 as a number; None for what is none."""
    if not re.fullmatch(r"\d{1,3}(\.\d{3})*,\d{2}", text):
        return None
    return Decimal(text.replace(".", "").replace(",", "."))


def date_of(text):
    day, month, year = text.split(".")
    return dt.date(int(year), int(month), int(day))


def order_lines(day):
    rows = []
    for name, contents in versions(day, "erp/orders", r"^orders_.*\.csv$").items():
        # The last version whose every quantity reads; one that does not is held.
        good = None
        for content in contents:
            lines = list(csv.DictReader(io.StringIO(content.decode("cp1252")), delimiter=";"))
            if all(norwegian(line["quantity"]) is not None for line in lines):
                good = lines
        for line in good or []:
            quantity, price = norwegian(line["quantity"]), norwegian(line["unit_price"])
            rows.append(
                {
                    "file_name": name,
                    "order_no": line["order_no"],
                    "line_no": int(line["line_no"]),
                    "supplier_no": line["supplier_no"],
                    "material_no": line["material_no"],
                    "order_date": date_of(line["order_date"]),
                    "delivery_date": date_of(line["delivery_date"]),
                    "quantity": money(quantity, "0.001"),
                    "unit": line["unit"],
                    "unit_price": price,
                    "currency": line["currency"],
                    "amount": money(quantity * price),
                    "project": line["project"],
                    "note": line["note"].strip() or None,
                    "cost_center": line.get("cost_center"),
                }
            )
    return rows


def suppliers(day):
    """Every version of every supplier, the way a type 2 dimension keeps them."""
    tracked = ["name", "country", "currency", "payment_days", "risk_class"]
    kept, current = [], {}
    for each in DAYS:
        if each > day:
            break
        content = (ESTATE / "deliveries" / each / "erp/suppliers/suppliers.csv").read_text("utf-8")
        register = {line["supplier_no"]: line for line in csv.DictReader(io.StringIO(content))}
        for number, line in register.items():
            line = {key: value for key, value in line.items() if key != "exported_at"}
            line["terms_since"] = dt.date.fromisoformat(line["terms_since"])
            known = current.get(number)
            if known and all(known[key] == line[key] for key in tracked):
                known.update(line)  # a telephone number is written into the version there is
                continue
            if known:
                known["is_current"] = 0
            current[number] = {**line, "is_current": 1}
            kept.append(current[number])
        gone = [number for number in current if number not in register]
        # More than a fifth gone is a file cut short, not suppliers who left.
        if len(gone) <= 0.20 * len(current):
            for number in gone:
                current.pop(number)["is_current"] = 0
    return kept


def materials(day):
    kept = {}
    for content in [v[-1] for _, v in sorted(versions(day, "erp/materials", r"\.zip$").items())]:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            root = ET.fromstring(archive.read("catalogue.xml"))
        listed = set()
        for item in root.iter("material"):
            number, hazard = item.get("no"), item.find("hazard")
            listed.add(number)
            kept[number] = {
                "material_no": number,
                "description": item.findtext("description"),
                "group": item.findtext("group"),
                "unit": item.get("unit"),
                "un_number": hazard.get("un") if hazard is not None else None,
                "is_hazard": hazard is not None,
                "is_deleted": False,
            }
        for number in kept.keys() - listed:
            kept[number]["is_deleted"] = True
    return list(kept.values())


def sheet(content, name):
    """The rows of a sheet of an .xlsx, each a list of texts by column."""
    space = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        names = [one.get("name") for one in ET.fromstring(archive.read("xl/workbook.xml")).iterfind(".//m:sheet", space)]
        data = ET.fromstring(archive.read(f"xl/worksheets/sheet{names.index(name) + 1}.xml"))
    for row in data.iterfind(".//m:row", space):
        yield ["".join(cell.itertext()) for cell in row.iterfind("m:c", space)]


def price_agreements(day):
    newest = sorted(versions(day, "erp/agreements", r"\.xlsx$").items())[-1][1][-1]
    rows = list(sheet(newest, "Prices"))[2:]
    first_day = dt.date(1899, 12, 30)
    for cells in rows[1:]:
        line = dict(zip(rows[0], cells))
        yield {
            "supplier_no": line["supplier_no"],
            "material_no": line["material_no"],
            "agreed_price": money(line["agreed_price"]),
            "currency": line["currency"],
            "valid_from": first_day + dt.timedelta(days=int(line["valid_from"])),
            "valid_to": first_day + dt.timedelta(days=int(line["valid_to"])),
        }


def goods_receipts(day):
    kept = {}
    for _, contents in sorted(versions(day, "warehouse/receipts", r"\.json$").items()):
        for receipt in json.loads(contents[-1])["receipts"]:
            at = dt.datetime.fromisoformat(receipt["receivedAt"]).astimezone(dt.timezone.utc)
            for line in receipt["lines"]:
                kept.setdefault(
                    (receipt["receiptNo"], line["no"]),
                    {
                        "receipt_no": receipt["receiptNo"],
                        "line_no": line["no"],
                        "order_no": receipt["orderNo"],
                        "received_at": at.strftime("%Y-%m-%d %H:%M:%S"),
                        "material_no": line["material"],
                        "quantity": money(str(line["quantity"]), "0.001"),
                        "passed": line["inspection"]["passed"],
                    },
                )
    return list(kept.values())


def messages(content):
    """The INVOIC messages of an EDIFACT file: each a list of segments, a segment
    a list of elements, an element a list of components. None when a trailer
    counts other than what is there."""
    text = content.decode("latin-1")[9:]  # after UNA:+.? '
    split = lambda text, mark: re.split(r"(?<!\?)" + re.escape(mark), text)
    segments = [
        [[part.replace("?", "") for part in split(element, ":")] for element in split(segment.strip(), "+")]
        for segment in split(text, "'")
        if segment.strip()
    ]
    found = []
    for segment in segments:
        if segment[0] == ["UNH"]:
            found.append([])
        if found and segment[0] not in (["UNZ"],):
            found[-1].append(segment)
        if segment[0] == ["UNT"] and int(segment[1][0]) != len(found[-1]):
            return None
    return found


def invoices(day):
    """{(supplier, invoice): (header, lines)}, from the newest good file of each."""
    kept = {}
    for name, contents in sorted(versions(day, "edi/invoices", r"\.edi$").items()):
        good = [read for read in map(messages, contents) if read is not None]
        for message in good[-1] if good else []:
            header, lines, in_summary = {}, [], False
            for tag, *elements in message:
                tag = tag[0]
                if tag == "BGM":
                    header["invoice_no"] = elements[1][0]
                elif tag == "DTM":
                    header["invoice_date"] = dt.datetime.strptime(elements[0][1], "%Y%m%d").date()
                elif tag == "RFF":
                    header["order_no"] = elements[0][1]
                elif tag == "NAD" and elements[0][0] == "SU":
                    header["supplier_no"] = elements[1][0]
                elif tag == "CUX":
                    header["currency"] = elements[0][1]
                elif tag == "LIN":
                    lines.append({"line_no": int(elements[0][0]), "material_no": elements[2][0]})
                elif tag == "QTY":
                    lines[-1].update(quantity=money(elements[0][1], "0.001"), unit=elements[0][2])
                elif tag == "PRI":
                    lines[-1]["unit_price"] = money(elements[0][1])
                elif tag == "UNS":
                    in_summary = True
                elif tag == "MOA" and not in_summary:
                    lines[-1]["amount"] = money(elements[0][1])
            kept[(header["supplier_no"], header["invoice_no"])] = (header, lines)
    return kept


def invoice_headers(day):
    for header, _ in invoices(day).values():
        yield {name: header[name] for name in ("supplier_no", "invoice_no", "order_no", "invoice_date", "currency")}


def invoice_lines(day):
    for (supplier, number), (_, lines) in invoices(day).items():
        for line in lines:
            yield {"supplier_no": supplier, "invoice_no": number, **line}


def exchange_rates(_day):
    text = next((ESTATE / "tools/recorded").glob("*.xml")).read_text("utf-8")
    for series in re.findall(r"<Series .*?</Series>", text, re.S):
        currency = re.search(r'BASE_CUR="(\w+)"', series)[1]
        unit_mult = int(re.search(r'UNIT_MULT="(\d+)"', series)[1])
        for day, value in re.findall(r'TIME_PERIOD="([\d-]+)" OBS_VALUE="([\d.]+)"', series):
            yield {
                "currency": currency,
                "rate_date": dt.date.fromisoformat(day),
                "rate": money(value, "0.000001"),
                "nok_per_unit": money(Decimal(value) / 10**unit_mult, "0.00000001"),
            }


def in_kroner(currency, day, rates):
    """The rate of the day, or of the last day before it that has one."""
    if currency == "NOK":
        return Decimal(1)
    return max((date, rate) for date, rate in rates[currency].items() if date <= day)[1]


def rates_by_currency():
    rates = {}
    for row in exchange_rates(None):
        rates.setdefault(row["currency"], {})[row["rate_date"]] = row["nok_per_unit"]
    return rates


def invoice_match(day, tolerance=Decimal("0.02")):
    rates, orders = rates_by_currency(), {(row["order_no"], row["line_no"]): row for row in order_lines(day)}
    # The terms in force on the day of the invoice, also of a supplier who has
    # left: the bill is still due.
    terms = {}
    for row in suppliers(day):
        terms.setdefault(row["supplier_no"], {})[row["terms_since"]] = int(row["payment_days"])
    received, so_far = {}, {}
    for row in goods_receipts(day):
        at = (row["order_no"], row["line_no"])
        received[at] = received.get(at, 0) + row["quantity"]
    every = [(header, line) for header, lines in invoices(day).values() for line in lines]
    for header, line in sorted(every, key=lambda one: (one[0]["invoice_date"], one[0]["invoice_no"])):
        at = (header["order_no"], line["line_no"])
        order = orders.get(at)
        so_far[at] = so_far.get(at, 0) + line["quantity"]
        if order is None:
            verdict = "no order"
        elif line["unit_price"] > order["unit_price"] * (1 + tolerance):
            verdict = "price"
        elif so_far[at] > received.get(at, 0):
            verdict = "not received"
        else:
            verdict = "pay"
        agreed = terms[header["supplier_no"]]
        in_force = max(since for since in agreed if since <= header["invoice_date"])
        due = header["invoice_date"] + dt.timedelta(days=agreed[in_force])
        while not is_working_day(due):
            due += dt.timedelta(days=1)
        yield {
            "supplier_no": header["supplier_no"],
            "invoice_no": header["invoice_no"],
            "line_no": line["line_no"],
            "order_no": header["order_no"],
            "invoice_date": header["invoice_date"],
            "due_date": due,
            "quantity": line["quantity"],
            "received_quantity": money(received.get(at, 0), "0.001"),
            "unit_price": line["unit_price"],
            "order_price": order and order["unit_price"],
            "currency": header["currency"],
            "amount": line["amount"],
            "amount_nok": money(line["amount"] * in_kroner(header["currency"], header["invoice_date"], rates)),
            "verdict": verdict,
        }


def verdict_log(day):
    """Each line as it was on the first day it was so."""
    seen = []
    before = []
    for each in DAYS:
        if each > day:
            break
        now = list(invoice_match(each))
        seen += [row for row in now if row not in before]
        before = now
    return seen


def open_commitments(day):
    rates, invoiced, open_ = rates_by_currency(), {}, {}
    for header, lines in invoices(day).values():
        for line in lines:
            at = (header["order_no"], line["line_no"])
            invoiced[at] = invoiced.get(at, 0) + line["quantity"]
    for row in order_lines(day):
        rest = row["quantity"] - invoiced.get((row["order_no"], row["line_no"]), 0)
        if rest > 0:
            lines, total = open_.get(row["project"], (0, 0))
            rate = in_kroner(row["currency"], dt.date.max, rates)
            open_[row["project"]] = (lines + 1, total + rest * row["unit_price"] * rate)
    return [{"project": project, "open_lines": lines, "open_nok": money(total)} for project, (lines, total) in open_.items()]


def fact_purchases(day):
    for row in order_lines(day):
        yield {
            **{key: row[key] for key in ("order_no", "line_no", "supplier_no", "material_no", "quantity", "unit_price", "amount")},
            "date_key": int(f"{row['order_date']:%Y%m%d}"),
            "delivery_date_key": int(f"{row['delivery_date']:%Y%m%d}"),
        }


# --------------------------------------------------------------------------
# Finance
# --------------------------------------------------------------------------


def holidays(year):
    """Norway's public holidays. Easter Sunday by the rule of Gauss and Meeus."""
    a, b, c = year % 19, year // 100, year % 100
    h = (19 * a + b - b // 4 - (b - (b + 8) // 25 + 1) // 3 + 15) % 30
    l = (32 + 2 * (b % 4) + 2 * (c // 4) - h - c % 4) % 7
    m = (a + 11 * h + 22 * l) // 451
    easter = dt.date(year, (h + l - 7 * m + 114) // 31, (h + l - 7 * m + 114) % 31 + 1)
    moving = [-3, -2, 0, 1, 39, 49, 50]
    fixed = [(1, 1), (5, 1), (5, 17), (12, 25), (12, 26)]
    return {easter + dt.timedelta(days=n) for n in moving} | {dt.date(year, *day) for day in fixed}


def is_working_day(day):
    return day.weekday() < 5 and day not in holidays(day.year)


def dim_date(_day):
    day, in_month = dt.date(2026, 1, 1), 0
    while day.year == 2026:
        in_month = (0 if day.day == 1 else in_month) + is_working_day(day)
        iso = day.isocalendar()
        yield {
            "date_key": int(f"{day:%Y%m%d}"),
            "date": day,
            "month_name": f"{day:%B}",
            "iso_year": iso.year,
            "iso_week_number": iso.week,
            "pay_week": f"{iso.year}-W{iso.week:02d}",
            "is_weekend": day.weekday() >= 5,
            "is_holiday": day in holidays(day.year),
            "is_working_day": is_working_day(day),
            "working_day_of_month": in_month,
        }
        day += dt.timedelta(days=1)


def dim_date_owner(_day):
    day = dt.date(2025, 4, 1)
    while day <= dt.date(2027, 3, 31):
        month = (day.month - 4) % 12 + 1
        year = day.year + (day.month >= 4)  # called by the year it ends in
        yield {
            "date_key": int(f"{day:%Y%m%d}"),
            "fiscal_year": year,
            "fiscal_quarter": (month - 1) // 3 + 1,
            "fiscal_month": month,
            "fiscal_label": f"FY{year} Q{(month - 1) // 3 + 1}",
        }
        day += dt.timedelta(days=1)


# --------------------------------------------------------------------------
# What is held to what
# --------------------------------------------------------------------------

TYPES = {
    "amount": "DECIMAL(18,2)",
    "amount_nok": "DECIMAL(18,2)",
    "agreed_price": "DECIMAL(18,2)",
    "open_nok": "DECIMAL(18,2)",
    "order_price": "DECIMAL(18,2)",
    "unit_price": "DECIMAL(18,2)",
    "quantity": "DECIMAL(18,3)",
    "received_quantity": "DECIMAL(18,3)",
    "rate": "DECIMAL(18,6)",
    "nok_per_unit": "DECIMAL(18,8)",
    "received_at": "TIMESTAMP",
    **operations.TYPES,
    **people.TYPES,
    **wells.TYPES,
    **subsurface.TYPES,
}


def type_of(column, value):
    """The type a column is read back as: by its name, or by its values."""
    if column in TYPES:
        return TYPES[column]
    if isinstance(value, bool) or column.startswith("is_"):
        return "BOOLEAN" if isinstance(value, bool) else "INT"
    if isinstance(value, int) or column == "payment_days":
        return "INT"
    if isinstance(value, dt.datetime):
        return "TIMESTAMP"
    if isinstance(value, dt.date):
        return "DATE"
    return "STRING"


# subject: [(table, what makes its rows, the rows of the table to compare,
#            column expressions where the table's name for one differs,
#            columns the source has only from 31 March on)]
CHECKS = {
    "purchasing": [
        ("nordhavet.bronze.order_lines", order_lines, "", {"file_name": "df_file_name"}, ["cost_center"]),
        ("nordhavet.gold.dim_supplier", suppliers, "", {"is_current": "df_is_current"}),
        ("nordhavet.silver.materials", materials, "", {"group": "`group`", "is_deleted": "df_deleted_at IS NOT NULL"}),
        ("nordhavet.silver.price_agreements", price_agreements, "", {}),
        ("nordhavet.silver.goods_receipts", goods_receipts, "", {}),
        ("nordhavet.silver.invoices", invoice_headers, "", {}),
        ("nordhavet.silver.invoice_lines", invoice_lines, "", {}),
        ("nordhavet.gold.fact_purchases", fact_purchases, "", {}, ["cost_center"]),
        ("nordhavet.gold.invoice_match", invoice_match, "", {}),
        ("nordhavet.gold.verdict_log", verdict_log, "", {}),
        ("nordhavet.gold.open_commitments", open_commitments, "", {}),
    ],
    "finance": [
        ("nordhavet.silver.exchange_rates", exchange_rates, "", {}),
        ("nordhavet.gold.dim_date", dim_date, "year = 2026", {}),
        ("nordhavet.gold.dim_date_owner", dim_date_owner, "", {}),
    ],
    "operations": operations.TABLES,
    "people": people.TABLES,
    **subsurface.TABLES,
    "wells": wells.TABLES + subsurface.TABLES["wells"],
    "deliver": [
        (
            "nordhavet.qc.sent_payments",
            deliver.sent_payments(invoice_match),
            "",
            {
                "month": deliver.folders(3, 2),
                "invoice_date": "CAST(invoice_date AS DATE)",
                "due_date": "CAST(due_date AS DATE)",
            },
        ),
        ("nordhavet.qc.sent_production", deliver.sent_production, "", {"file_name": "df_file_name"}),
        ("nordhavet.qc.sent_hired_items", deliver.sent_hired_items, "", {}),
        (
            "nordhavet.qc.sent_curves",
            deliver.sent_curves,
            "",
            {
                "wellbore": deliver.folders(3),
                "run": deliver.folders(2),
            },
        ),
    ],
}

# What a subject's check does before it compares.
BEFORE = {"deliver": deliver.READ_BACK}


def text_of(value):
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, dt.datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(value)


def write_checks():
    expected, checks = ESTATE / "expected", ESTATE / "checks"
    expected.mkdir(exist_ok=True)
    checks.mkdir(exist_ok=True)
    new_columns = [NEW_COLUMNS]
    for subject, tables in CHECKS.items():
        parts = [HEADER.format(subject=subject, last=DAYS[-1]), BEFORE.get(subject, "")]
        for table, model, only, names, *later in tables:
            short = table.rsplit(".", 1)[1]
            by_day = {day: [dict(row) for row in model(day)] for day in DAYS}
            columns = []
            for rows in by_day.values():
                for row in rows:
                    columns += [column for column in row if column not in columns]
            sample = {c: next((r[c] for rows in by_day.values() for r in rows if r.get(c) is not None), "") for c in columns}
            with open(expected / f"{short}.csv", "w", encoding="utf-8", newline="\n") as file:
                writer = csv.writer(file, lineterminator="\n")
                writer.writerow(["day"] + columns)
                for day, rows in by_day.items():
                    writer.writerows(sorted([day] + [text_of(row.get(column)) for column in columns] for row in rows))
            declared = ",\n    ".join(f"{'`group`' if c == 'group' else c} {type_of(c, sample[c])}" for c in columns)

            def check(columns):
                plain = ", ".join(f"`{c}`" if c == "group" else c for c in columns)
                found = ", ".join(f"{names[c]} AS {'`group`' if c == 'group' else c}" if c in names else c for c in columns)
                where = f"\n  WHERE {only}" if only else ""
                return CHECK.format(table=table, short=short, declared=declared, plain=plain, found=found, where=where)

            parts.append(check([column for column in columns if column not in (later or [[]])[0]]))
            if later:
                new_columns.append(check(columns))
        (checks / f"{subject}.sql").write_text("".join(parts), encoding="utf-8", newline="\n")
    (checks / "new_columns.sql").write_text("".join(new_columns), encoding="utf-8", newline="\n")


HEADER = """-- Holds the tables of {subject} to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_{subject}
  DESCRIPTION 'Compares the tables of {subject} with rows worked out without DeltaForge'
  TAGS 'check', '{subject}'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '{last}'
    DESCRIPTION 'The last day that was delivered and loaded';
"""

NEW_COLUMNS = f"""-- Holds the tables that got a new column on 31 March to what they must have,
-- that column among them. Run it from that day on: before it, the column is not
-- there.
--
-- Written by tools/expected.py. Do not edit it: change the script and run it
-- again.

PIPELINE check_new_columns
  DESCRIPTION 'Compares the tables that got a new column with rows worked out without DeltaForge'
  TAGS 'check'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '{DAYS[-1]}'
    DESCRIPTION 'The last day that was delivered and loaded, 31 March or later';
"""

CHECK = """
-- {table}
FLOW expected_{short}
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.{short}
  COLUMNS (
    day DATE,
    {declared}
  )
  WITH (FILE_PATTERN = '{short}.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT {plain}
  FROM nordhavet.expected.{short}
  WHERE day = $day
),
has AS (
  SELECT {found}
  FROM {table}{where}
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
"""


if __name__ == "__main__":
    write_checks()
