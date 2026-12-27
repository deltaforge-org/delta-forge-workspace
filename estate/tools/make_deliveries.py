#!/usr/bin/env python3
"""Write the source files of the estate: everything below ../deliveries.

Nordhavet Energy is a made-up company, and so are its suppliers, its people and
its numbers. The files are what its partners and systems would send on four
working days around the end of a quarter, faults included: a file that is
corrected later, one that is cut short, a price that does not match its order.

The same script always writes the same bytes, so the files are kept in the
repository and a change of one is seen in Git.

    pip install pyarrow fastavro numpy dliswriter segyio resfo pyshp
    python make_deliveries.py
"""

import datetime as dt
import io
import json
import random
import shutil
import xml.etree.ElementTree as ET
import zipfile
from decimal import Decimal
from xml.sax.saxutils import escape

import drilling
import operations
import people
import subsurface
import wells
from common import DAYS, DELIVERIES, FRIDAY, MONDAY, TUESDAY, WEDNESDAY, put, working_days

rng = random.Random(20260327)


# --------------------------------------------------------------------------
# What the company buys, and from whom
# --------------------------------------------------------------------------

# number: name, organisation number, country, currency, payment days, risk class
SUPPLIERS = {
    "S-1001": ["Polar Wireline AS", "900100101", "NO", "NOK", 30, "B"],
    "S-1002": ["Fjordstål Mekaniske AS", "900100202", "NO", "NOK", 30, "A"],
    "S-1003": ["Havbris Rigg og Løft AS", "900100303", "NO", "NOK", 45, "B"],
    "S-1004": ["Kystlinje Logistikk AS", "900100404", "NO", "NOK", 14, "A"],
    "S-1005": ["Bergtun Elektro AS", "900100505", "NO", "NOK", 30, "A"],
    "S-1006": ["Vestpumpe Service AS", "900100606", "NO", "NOK", 30, "C"],
    "S-1007": ["Norrøna Prosesskjemi AS", "900100707", "NO", "NOK", 60, "C"],
    "S-1008": ["Clydeside Valve Works Ltd", "SC900808", "GB", "GBP", 45, "B"],
    "S-1009": ["Esbjerg Offshore Supply A/S", "90010909", "DK", "DKK", 30, "B"],
    "S-1010": ["Hanse Messtechnik GmbH", "HRB901010", "DE", "EUR", 30, "A"],
    "S-1011": ["Skagen Safety A/S", "90011111", "DK", "DKK", 30, "A"],
    "S-1012": ["Bayou Subsea Inc", "90-1012120", "US", "USD", 60, "C"],
}

# number: description, unit, price in the supplier's currency, supplier
MATERIALS = {
    "M-2001": ['Gate valve 6", class 600', "EA", "3150.00", "S-1008"],
    "M-2002": ['Ball valve 2", fire safe', "EA", "890.50", "S-1008"],
    "M-2003": ["Structural steel S355, plate 20 mm", "KG", "24.80", "S-1002"],
    "M-2004": ["Handrail section, galvanised", "M", "412.00", "S-1002"],
    "M-2005": ["Methanol, bulk", "L", "7.35", "S-1007"],
    "M-2006": ["Corrosion inhibitor", "L", "61.20", "S-1007"],
    "M-2007": ["Pump seal kit P-300", "EA", "18450.00", "S-1006"],
    "M-2008": ["Cable, instrument, 2x1.5", "M", "38.75", "S-1005"],
    "M-2009": ["LED floodlight, Ex", "EA", "7290.00", "S-1005"],
    "M-2010": ["Pressure transmitter 0-400 bar", "EA", "1164.40", "S-1010"],
    "M-2011": ["Survival suit, offshore", "EA", "3895.00", "S-1011"],
    "M-2012": ["Lifting sling, 5 t", "EA", "1245.00", "S-1009"],
    "M-2013": ["Subsea connector, 12 pin", "EA", "2385.00", "S-1012"],
    "M-2014": ["Wireline logging, per run", "RUN", "485000.00", "S-1001"],
    "M-2015": ["Crane hire, per day", "DAY", "46500.00", "S-1003"],
    "M-2016": ["Supply vessel freight, per tonne", "T", "1380.00", "S-1004"],
}

PROJECTS = ["ISBRE-A", "ISBRE-SUBSEA", "TORSK-STUDY", "MAINTENANCE"]
BUYERS = ["Ingrid Solheim", "Jonas Kvamme", "Amina Yusuf", "Per Ødegård"]
QUANTITIES = {"EA": (1, 12), "KG": (200, 4000), "M": (20, 600), "L": (400, 9000), "RUN": (1, 3), "DAY": (1, 9), "T": (4, 60)}


class Line:
    def __init__(self, order_no, line_no, day, material):
        description, unit, price, supplier = MATERIALS[material]
        low, high = QUANTITIES[unit]
        self.order_no, self.line_no, self.order_date = order_no, line_no, day
        self.supplier, self.material, self.unit = supplier, material, unit
        self.quantity = Decimal(rng.randint(low, high))
        if unit in ("KG", "L", "T"):
            self.quantity += Decimal(rng.choice(["0", "0.5", "0.25"]))
        # A price moves a little from order to order.
        self.price = (Decimal(price) * (100 + rng.randint(-4, 4)) / 100).quantize(Decimal("0.01"))
        self.currency = SUPPLIERS[supplier][3]
        self.delivery_date = day + dt.timedelta(days=rng.choice([7, 10, 14, 21, 28]))
        self.project = rng.choice(PROJECTS)
        self.buyer = rng.choice(BUYERS)
        self.note = rng.choice(["", "", "", "Deliver to quay 4; call ahead", 'Mark the crate "ISBRE A"', "Certificate 3.1 with the goods"])
        self.cost_center = None


def order_book():
    """The orders by the day the ERP exports them, each a list of lines."""
    by_supplier = {}
    for material, (_, _, _, supplier) in MATERIALS.items():
        by_supplier.setdefault(supplier, []).append(material)
    number = 45100
    book = {day: [] for day in DAYS}
    history = list(working_days(dt.date(2026, 1, 5), FRIDAY))
    dates = sorted(rng.choice(history) for _ in range(40)) + [MONDAY] * 5 + [TUESDAY] * 5 + [WEDNESDAY] * 4
    for date in dates:
        number += 1
        order_no = f"00{number}"
        materials = by_supplier[rng.choice(list(SUPPLIERS))]
        lines = rng.randint(1, 3)
        for line_no in range(1, lines + 1):
            book[max(date, FRIDAY)].append(Line(order_no, line_no * 10, date, rng.choice(materials)))
    return book


# --------------------------------------------------------------------------
# erp/orders: the day's orders, CSV as the ERP writes it
# --------------------------------------------------------------------------


def norwegian(number, places=2):
    """1234.5 as 1.234,50"""
    text = f"{number:,.{places}f}"
    return text.replace(",", "\0").replace(".", ",").replace("\0", ".")


def quoted(text):
    return '"' + text.replace('"', '""') + '"' if any(c in text for c in ';"\n') else text


def orders_csv(lines, cost_centers=False):
    header = "order_no;line_no;supplier_no;material_no;order_date;delivery_date;quantity;unit;unit_price;currency;project;buyer;note"
    rows = [header + (";cost_center" if cost_centers else "")]
    for line in lines:
        cells = [
            line.order_no,
            str(line.line_no),
            line.supplier,
            line.material,
            f"{line.order_date:%d.%m.%Y}",
            f"{line.delivery_date:%d.%m.%Y}",
            getattr(line, "typed", None) or norwegian(line.quantity),
            line.unit,
            norwegian(line.price),
            line.currency,
            line.project,
            line.buyer,
            quoted(line.note),
        ]
        if cost_centers:
            cells.append(line.cost_center)
        rows.append(";".join(cells))
    # The ERP is an old one: Windows line ends, and Norwegian letters in one byte.
    return ("\r\n".join(rows) + "\r\n").encode("cp1252")


def orders(book):
    put(FRIDAY, "erp/orders/orders_20260327.csv", orders_csv(book[FRIDAY]))

    # Monday: somebody typed the letter O for a zero in a quantity.
    slip = book[MONDAY][2]
    slip.typed = "1O"
    put(MONDAY, "erp/orders/orders_20260330.csv", orders_csv(book[MONDAY]))

    # Tuesday: Monday's file is sent again, corrected, and the ERP has a new column.
    slip.typed, slip.quantity = None, Decimal(10)
    put(TUESDAY, "erp/orders/orders_20260330.csv", orders_csv(book[MONDAY]))
    for number, line in enumerate(book[TUESDAY] + book[WEDNESDAY]):
        line.cost_center = f"0{410 + number % 4}"
    put(TUESDAY, "erp/orders/orders_20260331.csv", orders_csv(book[TUESDAY], cost_centers=True))

    # Wednesday: Friday's file is sent again. One price was wrong and one line is withdrawn.
    friday = book[FRIDAY]
    friday[4].price += Decimal("100.00")
    del friday[7]
    put(WEDNESDAY, "erp/orders/orders_20260327.csv", orders_csv(friday))
    put(WEDNESDAY, "erp/orders/orders_20260401.csv", orders_csv(book[WEDNESDAY], cost_centers=True))


# --------------------------------------------------------------------------
# erp/suppliers: the whole register every day, always under one name
# --------------------------------------------------------------------------


def suppliers():
    phones = {number: f"+47 55 01 {at:02d} 00" for at, number in enumerate(SUPPLIERS, 10)}
    register = {number: list(values) for number, values in SUPPLIERS.items()}
    # Since when a supplier has had the payment days it has.
    since = dict.fromkeys(SUPPLIERS, "2025-01-01")

    def write(day, numbers):
        rows = ["supplier_no,name,org_no,country,currency,payment_days,terms_since,risk_class,phone,exported_at"]
        for number in numbers:
            name, org_no, country, currency, days, risk = register[number]
            known = f"{number},{name},{org_no},{country},{currency},{days},{since[number]},{risk},{phones[number]}"
            rows.append(f"{known},{day}T18:00:00Z")
        put(day, "erp/suppliers/suppliers.csv", "\n".join(rows) + "\n")

    write(FRIDAY, register)

    # Monday: Fjordstål gets 45 days from that day on, and Bergtun a new telephone
    # number.
    register["S-1002"][4], since["S-1002"] = 45, MONDAY
    phones["S-1005"] = "+47 55 01 99 00"
    write(MONDAY, register)

    # Tuesday: a new supplier, a risk class that changes, and Esbjerg is gone.
    register["S-1013"] = ["Tampen Forpleining AS", "900101313", "NO", "NOK", 30, "A"]
    phones["S-1013"], since["S-1013"] = "+47 55 01 23 00", TUESDAY
    register["S-1012"][5] = "B"
    del register["S-1009"]
    write(TUESDAY, register)

    # Wednesday: the export stopped after four suppliers. Nobody left the register.
    write(WEDNESDAY, list(register)[:4])


# --------------------------------------------------------------------------
# erp/materials: the catalogue, XML in a zip archive, when it has changed
# --------------------------------------------------------------------------

GROUPS = {"EA": "Equipment", "KG": "Steel", "M": "Steel and cable", "L": "Chemicals", "RUN": "Services", "DAY": "Services", "T": "Services"}
UN_NUMBERS = {"M-2005": "1230", "M-2006": "1760"}


def zipped(name, content):
    """An archive with one file, the same bytes every time it is made."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(zipfile.ZipInfo(name, (2026, 1, 1, 0, 0, 0)), content)
    return buffer.getvalue()


def materials():
    catalogue = {number: [text, unit] for number, (text, unit, _, _) in MATERIALS.items()}

    def write(day):
        root = ET.Element("catalogue", exported=f"{day}T17:30:00Z", system="MDM")
        for number, (text, unit) in catalogue.items():
            item = ET.SubElement(root, "material", no=number, unit=unit)
            ET.SubElement(item, "description").text = text
            ET.SubElement(item, "group").text = GROUPS[unit]
            if number in UN_NUMBERS:
                ET.SubElement(item, "hazard", un=UN_NUMBERS[number])
        ET.indent(root)
        text = ET.tostring(root, encoding="unicode", xml_declaration=False)
        content = '<?xml version="1.0" encoding="UTF-8"?>\n' + text + "\n"
        put(day, f"erp/materials/catalogue_{day:%Y%m%d}.zip", zipped("catalogue.xml", content.encode("utf-8")))

    write(FRIDAY)
    # Tuesday: one description is made clearer, one material is new, one is out.
    catalogue["M-2010"][0] = "Pressure transmitter 0-400 bar, HART"
    catalogue["M-2017"] = ["Ball valve 4\", fire safe", "EA"]
    del catalogue["M-2004"]
    write(TUESDAY)


# --------------------------------------------------------------------------
# erp/agreements: the frame agreements, a workbook a person keeps
# --------------------------------------------------------------------------


def workbook(sheets):
    """An .xlsx with the given sheets: {name: rows}. Text, numbers and dates."""
    names = list(sheets)
    main = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
    rel = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    head = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'

    def cell(column, row, value):
        at = f"{chr(65 + column)}{row}"
        if value is None:
            return ""
        if isinstance(value, dt.date):
            return f'<c r="{at}" s="1"><v>{(value - dt.date(1899, 12, 30)).days}</v></c>'
        if isinstance(value, (int, Decimal)):
            return f'<c r="{at}"><v>{value}</v></c>'
        return f'<c r="{at}" t="inlineStr"><is><t>{escape(value)}</t></is></c>'

    parts = {
        "[Content_Types].xml": head
        + '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        + '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        + '<Default Extension="xml" ContentType="application/xml"/>'
        + '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        + '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        + "".join(
            f'<Override PartName="/xl/worksheets/sheet{n}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            for n in range(1, len(names) + 1)
        )
        + "</Types>",
        "_rels/.rels": head
        + '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        + f'<Relationship Id="rId1" Type="{rel}/officeDocument" Target="xl/workbook.xml"/></Relationships>',
        "xl/workbook.xml": head
        + f'<workbook {main} xmlns:r="{rel}"><sheets>'
        + "".join(f'<sheet name="{escape(name)}" sheetId="{n}" r:id="rId{n}"/>' for n, name in enumerate(names, 1))
        + "</sheets></workbook>",
        "xl/_rels/workbook.xml.rels": head
        + '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        + "".join(f'<Relationship Id="rId{n}" Type="{rel}/worksheet" Target="worksheets/sheet{n}.xml"/>' for n in range(1, len(names) + 1))
        + f'<Relationship Id="rId{len(names) + 1}" Type="{rel}/styles" Target="styles.xml"/></Relationships>',
        "xl/styles.xml": head
        + f'<styleSheet {main}><fonts count="1"><font/></fonts><fills count="1"><fill/></fills><borders count="1"><border/></borders>'
        + '<cellStyleXfs count="1"><xf/></cellStyleXfs><cellXfs count="2"><xf/><xf numFmtId="14" applyNumberFormat="1"/></cellXfs></styleSheet>',
    }
    for n, name in enumerate(names, 1):
        rows = "".join(
            f'<row r="{r}">' + "".join(cell(c, r, value) for c, value in enumerate(row)) + "</row>"
            for r, row in enumerate(sheets[name], 1)
        )
        parts[f"xl/worksheets/sheet{n}.xml"] = head + f"<worksheet {main}><sheetData>{rows}</sheetData></worksheet>"
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in parts.items():
            archive.writestr(zipfile.ZipInfo(name, (2026, 1, 1, 0, 0, 0)), content)
    return buffer.getvalue()


def agreements():
    def write(day, starts, ends, change, leave_out=()):
        rows = [
            [f"Frame agreements from {starts:%d.%m.%Y}"],
            ["Kept by Purchasing. One line per material."],
            ["supplier_no", "material_no", "agreed_price", "currency", "valid_from", "valid_to", "contact"],
        ]
        for number, (_, _, price, supplier) in MATERIALS.items():
            if number not in leave_out:
                agreed = (Decimal(price) * change).quantize(Decimal("0.01"))
                rows.append([supplier, number, agreed, SUPPLIERS[supplier][3], starts, ends, chance.choice(BUYERS)])
        put(day, f"erp/agreements/agreements_{starts:%Y%m%d}.xlsx", workbook({"Read me": [["The prices are on the next sheet."]], "Prices": rows}))

    chance = random.Random("agreements")
    write(FRIDAY, dt.date(2026, 1, 1), dt.date(2026, 3, 31), Decimal("1.00"), ("M-2016",))
    # Wednesday is the first day of a quarter: a new workbook, two materials fewer.
    write(WEDNESDAY, dt.date(2026, 4, 1), dt.date(2026, 6, 30), Decimal("1.03"), ("M-2016", "M-2004", "M-2013"))


# --------------------------------------------------------------------------
# warehouse/receipts: what came in at the quay, a JSON document a day
# --------------------------------------------------------------------------


class Receipt:
    def __init__(self, number, at, line, quantity):
        self.number, self.at, self.line, self.quantity = number, at, line, quantity


def oslo(day, hour, minute):
    """A moment on the clock in Oslo, which went to summer time on 29 March."""
    offset = 2 if day >= dt.date(2026, 3, 29) else 1
    return dt.datetime.combine(day, dt.time(hour, minute), dt.timezone(dt.timedelta(hours=offset)))


def next_working_day(day):
    while day.weekday() >= 5:
        day += dt.timedelta(days=1)
    return day


def receive(book):
    """What was received of the lines ordered, up to the last day."""
    chance = random.Random("receipts")
    receipts, number = [], 30000
    for line in book[FRIDAY]:
        day = next_working_day(line.delivery_date + dt.timedelta(days=chance.randint(-2, 4)))
        if day <= line.order_date or chance.random() < 0.06:
            continue
        share = chance.choice([1, 1, 1, 1, Decimal("0.5"), Decimal("0.8")])
        first = (line.quantity * share).quantize(Decimal("1")) if share != 1 else line.quantity
        parts = [(day, max(first, Decimal(1)))]
        rest = line.quantity - parts[0][1]
        if rest > 0 and chance.random() < 0.6:
            parts.append((next_working_day(day + dt.timedelta(days=chance.randint(5, 12))), rest))
        for day, quantity in parts:
            receipts.append((oslo(day, chance.randint(7, 17), chance.randint(0, 59)), line, quantity))
    receipts.sort(key=lambda receipt: (receipt[0], receipt[1].order_no, receipt[1].line_no))
    made = []
    for at, line, quantity in receipts:
        if at.date() <= WEDNESDAY:
            number += 1
            made.append(Receipt(f"GR-{number}", at, line, quantity))
    return made


def receipts(made):
    before = None
    for day in DAYS:
        # Each file begins with the receipts of the day before, once more: the
        # warehouse sends them again in case the last file was lost.
        of_day = [one for one in made if (one.at.date() <= day and (before is None or one.at.date() >= before))]
        document = {
            "warehouse": {"code": "QUAY4", "name": "Quay 4, Tananger"},
            "sentAt": oslo(day, 18, 30).isoformat(),
            "receipts": [
                {
                    "receiptNo": one.number,
                    "receivedAt": one.at.isoformat(),
                    "orderNo": one.line.order_no,
                    "lines": [
                        {
                            "no": one.line.line_no,
                            "material": one.line.material,
                            "quantity": float(one.quantity),
                            "inspection": {"passed": True, "remark": None},
                        }
                    ],
                }
                for one in of_day
            ],
        }
        put(day, f"warehouse/receipts/receipts_{day:%Y%m%d}.json", json.dumps(document, ensure_ascii=False, indent=1) + "\n")
        before = day


# --------------------------------------------------------------------------
# edi/invoices: the suppliers' invoices, EDIFACT INVOIC D.96A
# --------------------------------------------------------------------------

NORDHAVET_GLN = "7080000099999"


class Invoice:
    def __init__(self, supplier, number, date, order_no, lines):
        # lines: (order line, quantity invoiced, price asked)
        self.supplier, self.number, self.date, self.order_no, self.lines = supplier, number, date, order_no, lines


def bill(made):
    """An invoice for each order's receipts of a day, faults included."""
    chance = random.Random("invoices")
    deliveries = {}
    for one in made:
        deliveries.setdefault((one.line.supplier, one.line.order_no, one.at.date()), []).append(one)
    invoices, numbers = [], {}
    for (supplier, order_no, day), parts in sorted(deliveries.items(), key=lambda item: (item[0][2], item[0])):
        date = next_working_day(day + dt.timedelta(days=chance.randint(1, 6)))
        if date > WEDNESDAY:
            continue
        numbers[supplier] = numbers.get(supplier, 700) + 1
        lines = [(one.line, one.quantity, one.line.price) for one in parts]
        invoices.append(Invoice(supplier, f"{supplier[2:]}-{numbers[supplier]}", date, order_no, lines))
    # The faults an accounts department lives with:
    line, quantity, price = invoices[5].lines[0]  # a price 8 percent above the order's
    invoices[5].lines[0] = (line, quantity, (price * Decimal("1.08")).quantize(Decimal("0.01")))
    line, quantity, price = invoices[9].lines[0]  # more than was received
    invoices[9].lines[0] = (line, quantity + 2, price)
    invoices[14].order_no = "0054114"  # an order number with its digits turned around
    line, quantity, price = invoices[20].lines[0]  # one percent above: within what is accepted
    invoices[20].lines[0] = (line, quantity, (price * Decimal("1.01")).quantize(Decimal("0.01")))
    return invoices


def edifact(text):
    """A text with the characters that mean something in EDIFACT released."""
    return "".join("?" + c if c in "?+:'" else c for c in text)


def invoic(supplier, day, invoices, wrong_count=False):
    name = SUPPLIERS[supplier][0]
    gln = f"70800000{supplier[2:]}1"
    reference = f"{supplier[2:]}{day:%y%m%d}"
    segments = ["UNA:+.? ", f"UNB+UNOC:3+{gln}:14+{NORDHAVET_GLN}:14+{day:%y%m%d}:1730+{reference}"]
    for number, invoice in enumerate(invoices, 1):
        body = [
            f"UNH+{number}+INVOIC:D:96A:UN:EAN008",
            f"BGM+380+{invoice.number}+9",
            f"DTM+137:{invoice.date:%Y%m%d}:102",
            f"RFF+ON:{invoice.order_no}",
            f"NAD+SU+{supplier}::92++{edifact(name)}",
            f"NAD+BY+{NORDHAVET_GLN}::9",
            f"CUX+2:{SUPPLIERS[supplier][3]}:4",
        ]
        total = Decimal(0)
        for line, quantity, price in invoice.lines:
            amount = (quantity * price).quantize(Decimal("0.01"))
            total += amount
            body += [
                f"LIN+{line.line_no}++{line.material}:SA",
                f"QTY+47:{quantity.normalize():f}:{line.unit}",
                f"MOA+203:{amount}",
                f"PRI+AAA:{price}",
            ]
        body += ["UNS+S", f"MOA+77:{total}"]
        count = len(body) + 1 + (3 if wrong_count and number == len(invoices) else 0)
        segments += body + [f"UNT+{count}+{number}"]
    segments.append(f"UNZ+{len(invoices)}+{reference}")
    return ("'\n".join([segments[0]]) + "'\n" + "'\n".join(segments[1:]) + "'\n").encode("latin-1")


def send_invoices(invoices):
    sent = None
    for day in DAYS:
        suppliers_of_day = sorted({one.supplier for one in invoices if (sent is None or one.date > sent) and one.date <= day})
        for supplier in suppliers_of_day:
            of_day = [one for one in invoices if one.supplier == supplier and (sent is None or one.date > sent) and one.date <= day]
            put(day, f"edi/invoices/INVOIC_{supplier}_{day:%Y%m%d}.edi", invoic(supplier, day, of_day))
        sent = day
    # Monday: one supplier sends February's last invoice a second time, in a new file.
    again = [one for one in invoices if one.supplier == "S-1002" and one.date <= FRIDAY][-1:]
    put(MONDAY, "edi/invoices/INVOIC_S-1002_20260330_copy.edi", invoic("S-1002", MONDAY, again))
    # Tuesday: a file was cut and mended by hand, so its count of segments is
    # wrong. Wednesday it comes whole, under the same name.
    late = [one for one in invoices if one.supplier == "S-1005" and one.date <= FRIDAY][:1]
    late = [Invoice("S-1005", "1005-790", TUESDAY, late[0].order_no, [(line, Decimal(1), price) for line, _, price in late[0].lines[:1]])]
    put(TUESDAY, "edi/invoices/INVOIC_S-1005_20260331_extra.edi", invoic("S-1005", TUESDAY, late, wrong_count=True))
    put(WEDNESDAY, "edi/invoices/INVOIC_S-1005_20260331_extra.edi", invoic("S-1005", TUESDAY, late))


# --------------------------------------------------------------------------


def main():
    if DELIVERIES.exists():
        shutil.rmtree(DELIVERIES)
    book = order_book()
    received = receive(book)
    invoices = bill(received)
    orders(book)
    suppliers()
    materials()
    agreements()
    receipts(received)
    send_invoices(invoices)
    operations.write()
    people.write()
    wells.write()
    drilling.write()
    subsurface.write()


if __name__ == "__main__":
    main()
