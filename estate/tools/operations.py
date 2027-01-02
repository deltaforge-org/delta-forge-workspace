"""What the platform Isbre A sends: sensor readings, alarms, the equipment
register, work orders, changes of what is hired, work permits, the lists of its store room,
production volumes, vibration of its pumps and the levels of its tanks."""

import datetime as dt
import io
import json
import math
import random
import struct
from decimal import Decimal

import fastavro
import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq

from common import DAYS, FRIDAY, MONDAY, TUESDAY, WEDNESDAY, put

UTC = dt.timezone.utc
rng = random.Random(1101)

# tag: description, area, maker, unit, a usual value, how much it moves
SENSORS = {
    "PT-1101": ["Wellhead pressure, NH-21", "WELLHEAD", "Hanse Messtechnik", "bar", 182.0, 1.5],
    "PT-1102": ["Wellhead pressure, NH-22", "WELLHEAD", "Hanse Messtechnik", "bar", 176.5, 1.2],
    "TT-1101": ["Wellhead temperature, NH-21", "WELLHEAD", "Hanse Messtechnik", "degC", 78.4, 0.6],
    "FT-2001": ["Oil flow after separator", "PROCESS", "Hanse Messtechnik", "Sm3/h", 212.0, 6.0],
    "LT-3001": ["Level in the first stage separator", "PROCESS", "Hanse Messtechnik", "%", 51.0, 2.5],
}

EQUIPMENT = {
    "P-301A": ['Export pump A, 6" discharge', "PROCESS", "Vestpumpe", "2014-08-18"],
    "P-301B": ['Export pump B, 6" discharge', "PROCESS", "Vestpumpe", "2014-08-18"],
    "P-410": ["Fire water pump, diesel", "UTILITY", "Vestpumpe", "2014-09-02"],
    "K-201": ["Gas compressor, first stage", "PROCESS", "Norrøna", "2015-01-20"],
    "V-3001": ["First stage separator", "PROCESS", "Fjordstål", "2014-06-11"],
    "XV-1101": ['Wing valve NH-21, 5 1/8"', "WELLHEAD", "Clydeside", "2014-10-05"],
    "XV-1102": ['Wing valve NH-22, 5 1/8"', "WELLHEAD", "Clydeside", "2015-03-14"],
}


def at(day, hour=0, minute=0, second=0):
    return dt.datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=UTC)


def days_since(day):
    """The days the platform reports on in a delivery: the weekend comes with
    Monday."""
    first = {FRIDAY: FRIDAY, MONDAY: MONDAY - dt.timedelta(days=2)}.get(day, day)
    while first <= day:
        yield first
        first += dt.timedelta(days=1)


# --------------------------------------------------------------------------
# Sensor readings: Protobuf, a file for every six hours
# --------------------------------------------------------------------------


def varint(number):
    out = bytearray()
    number &= (1 << 64) - 1
    while number > 0x7F:
        out.append(number & 0x7F | 0x80)
        number >>= 7
    out.append(number)
    return bytes(out)


def text(field, value):
    raw = value if isinstance(value, bytes) else value.encode("utf-8")
    return varint(field << 3 | 2) + varint(len(raw)) + raw


def number(field, value):
    return varint(field << 3) + varint(value) if value else b""


def double(field, value):
    return varint(field << 3 | 1) + struct.pack("<d", value)


def instant(field, moment):
    """google.protobuf.Timestamp"""
    return text(field, number(1, int(moment.timestamp())))


def batch(gateway, platform, start, sensors=SENSORS, minutes=30):
    out = text(1, gateway) + text(2, platform) + instant(3, start + dt.timedelta(hours=6))
    moment = start
    while moment < start + dt.timedelta(hours=6):
        for tag, (_, _, _, unit, usual, moves) in sensors.items():
            value = round(usual + moves * math.sin(moment.timestamp() / 9000) + rng.uniform(-moves, moves) / 5, 3)
            quality = 0
            if rng.random() < 0.01:
                quality, value = 2, 0.0  # BAD: the signal was lost
            elif rng.random() < 0.02:
                quality = 1
            out += text(4, text(1, tag) + instant(2, moment) + double(3, value) + number(4, quality) + text(5, unit))
        moment += dt.timedelta(minutes=minutes)
    return out


def readings():
    # The gateway writes a file when its six hours are over; the batch runs at
    # 18 UTC. What is written after that comes with the next delivery.
    cut = None
    for day in DAYS:
        periods = [(d, h) for d in days_since(day) for h in (0, 6, 12, 18)]
        before = {FRIDAY: None, MONDAY: FRIDAY, TUESDAY: MONDAY, WEDNESDAY: TUESDAY}[day]
        if before:
            periods.insert(0, (before, 18))
        for d, hour in periods:
            if d == day and hour == 18:
                continue
            content = batch("GW-ISB-01", "ISBRE-A", at(d, hour))
            path = f"operations/gateway/isbre-a/{d:%Y/%m/%d}/readings_{hour:02}.pb"
            if (day, d, hour) == (TUESDAY, TUESDAY, 6):
                # The line to shore broke while this file was sent. It comes
                # whole the day after.
                cut = (path, content)
                content = content[: len(content) * 6 // 10]
            put(day, path, content)
    put(WEDNESDAY, *cut)
    # The maker's test bench writes to the same place.
    bench = batch("GW-BENCH", "WORKSHOP", at(MONDAY, 6))
    put(MONDAY, f"operations/gateway/bench/{MONDAY:%Y/%m/%d}/readings_06.pb", bench)


# --------------------------------------------------------------------------
# Alarms: NDJSON, an object a line
# --------------------------------------------------------------------------

# tag: what it says, priority, limit, and which side of the limit is wrong
ALARMS = {
    "PT-1101": ["Pressure high", 1, "184.0", 1],
    "PT-1102": ["Pressure low", 2, "174.0", -1],
    "TT-1101": ["Temperature high", 3, "79.0", 1],
    "LT-3001": ["Level high", 2, "54.0", 1],
    "P-301A": ["Vibration high", 2, "7.1", 1],
    "P-301B": ["Vibration high", 2, "7.1", 1],
    "K-201": ["Surge margin low", 1, "10.0", -1],
}


def alarms():
    number = 88120
    for day in DAYS:
        lines = []
        for d in days_since(day):
            moments = sorted(at(d) + dt.timedelta(seconds=rng.randrange(18 * 3600)) for _ in range(rng.randint(9, 14)))
            for moment in moments:
                number += 1
                tag = rng.choice(list(ALARMS))
                words, priority, limit, side = ALARMS[tag]
                over = (Decimal(limit) * Decimal(1000 + side * rng.randint(2, 60)) / 1000).quantize(Decimal("0.01"))
                alarm = {
                    "alarmNo": number,
                    "tag": tag,
                    "raisedAt": f"{moment:%Y-%m-%dT%H:%M:%SZ}",
                    "clearedAt": f"{moment + dt.timedelta(seconds=rng.randint(20, 5400)):%Y-%m-%dT%H:%M:%SZ}"
                    if rng.random() < 0.9
                    else None,
                    "priority": priority,
                    "reading": {"value": str(over), "limit": limit},
                    "loop": f"0{rng.randint(10, 24)}",
                    "text": words,
                }
                if day >= TUESDAY:
                    alarm["shift"] = "day" if 5 <= moment.hour < 17 else "night"
                lines.append(json.dumps(alarm, ensure_ascii=False))
        if day == MONDAY:
            # Above what the instrument can show, it says OVR in place of a number.
            alarm = json.loads(lines[7])
            alarm["reading"]["value"] = "OVR"
            lines[7] = json.dumps(alarm, ensure_ascii=False)
        if day == TUESDAY:
            # The logger restarted in the middle of a line.
            lines[4] = lines[4][:61]
        put(day, f"operations/alarms/alarms_{day:%Y%m%d}.ndjson", "\n".join(lines) + "\n")


# --------------------------------------------------------------------------
# The equipment register: CSV with backslashes before its quotes
# --------------------------------------------------------------------------


def equipment():
    def register(rows):
        lines = ["tag,description,area,maker,installed,drawing"]
        for tag, (description, area, maker, installed) in rows.items():
            said = description.replace("\\", "\\\\").replace('"', '\\"')
            lines.append(f'{tag},"{said}",{area},{maker},{installed},"{"ISB-A-" + tag}"')
        return "\n".join(lines) + "\n"

    rows = {tag: [d, a, m, "2014-07-01"] for tag, (d, a, m, *_) in SENSORS.items()} | EQUIPMENT
    put(FRIDAY, "operations/equipment/equipment.csv", register(rows))
    # Monday's export was cut short: it ends inside a quoted value.
    whole = register(rows)
    put(MONDAY, "operations/equipment/equipment.csv", whole[: whole.index("First stage separator") + 11])
    # Tuesday it is whole again, with a pump more and a valve taken down.
    rows = dict(rows) | {"P-411": ["Fire water pump, electric", "UTILITY", "Vestpumpe", "2026-03-30"]}
    rows["K-201"] = ["Gas compressor, first stage, rebuilt", "PROCESS", "Norrøna", "2015-01-20"]
    del rows["XV-1102"]
    put(TUESDAY, "operations/equipment/equipment.csv", register(rows))


# --------------------------------------------------------------------------
# Work orders: Avro, every order of the last ten years in each file
# --------------------------------------------------------------------------

WORK_ORDER = {
    "type": "record",
    "name": "WorkOrder",
    "namespace": "nordhavet.maintenance",
    "fields": [
        {"name": "work_order_no", "type": "string"},
        {"name": "tag", "type": "string"},
        {"name": "title", "type": "string"},
        {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["OPEN", "STARTED", "DONE", "CANCELLED"]}},
        {"name": "created_on", "type": {"type": "int", "logicalType": "date"}},
        {"name": "due_on", "type": ["null", {"type": "int", "logicalType": "date"}], "default": None},
        {
            "name": "hours",
            "type": ["null", {"type": "bytes", "logicalType": "decimal", "precision": 8, "scale": 2}],
            "default": None,
        },
        {"name": "exported_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    ],
}


def work_orders():
    titles = {
        "P-301A": "Change of mechanical seal",
        "P-301B": "Vibration, find the cause",
        "P-410": "Yearly test",
        "K-201": "Rebuild of first stage",
        "PT-1102": "Calibration",
        "XV-1101": "Leak test of wing valve",
        "V-3001": "Inspection of the inside",
        "LT-3001": "Calibration",
    }
    orders = {}

    def new(number, tag, status, created, due, hours):
        orders[number] = {
            "work_order_no": number,
            "tag": tag,
            "title": titles[tag],
            "status": status,
            "created_on": dt.date.fromisoformat(created),
            "due_on": dt.date.fromisoformat(due) if due else None,
            "hours": Decimal(hours) if hours else None,
        }

    def export(day):
        rows = [dict(order, exported_at=at(day, 17, 45)) for _, order in sorted(orders.items())]
        out = io.BytesIO()
        marker = f"nordhavet-{day:%y%m%d}".encode()
        fastavro.writer(out, fastavro.parse_schema(dict(WORK_ORDER)), rows, sync_marker=marker)
        put(day, f"operations/maintenance/workorders_{day:%Y%m%d}.avro", out.getvalue())

    new("WO-15-0007", "V-3001", "DONE", "2015-02-11", "2015-05-01", "38.50")
    new("WO-25-0311", "P-410", "DONE", "2025-11-03", "2025-11-28", "12.00")
    new("WO-26-0012", "K-201", "STARTED", "2026-01-14", "2026-04-15", "210.25")
    new("WO-26-0031", "PT-1102", "OPEN", "2026-02-23", "2026-04-10", None)
    new("WO-26-0035", "XV-1101", "OPEN", "2026-03-02", "2026-03-31", None)
    new("WO-26-0038", "P-301A", "DONE", "2026-03-09", "2026-03-20", "16.75")
    new("WO-26-0040", "LT-3001", "OPEN", "2026-03-19", None, None)
    export(FRIDAY)
    # Monday: the oldest order has gone to the archive, one is done, one new.
    del orders["WO-15-0007"]
    orders["WO-26-0035"].update(status="DONE", hours=Decimal("6.50"))
    new("WO-26-0043", "P-410", "OPEN", "2026-03-30", "2026-04-30", None)
    export(MONDAY)
    # Tuesday: one is cancelled. The export still has it, with that status.
    orders["WO-26-0040"].update(status="CANCELLED")
    export(TUESDAY)
    # Wednesday: one was made by mistake and deleted; the pump gets its order.
    del orders["WO-26-0043"]
    new("WO-26-0044", "P-301B", "OPEN", "2026-04-01", "2026-04-08", None)
    export(WEDNESDAY)


# --------------------------------------------------------------------------
# Hired equipment: CSV, only what changed, and when it did
# --------------------------------------------------------------------------


def hire():
    def changes(day, *rows):
        lines = ["op,item_no,description,supplier_no,location,day_rate,changed_at", *rows]
        put(day, f"operations/hire/changes_{day:%Y%m%d}.csv", "\n".join(lines) + "\n")

    changes(
        FRIDAY,
        "I,H-101,Air compressor,S-1003,Quay 4,1850.00,2026-03-23T07:00:00Z",
        "I,H-102,Welding container,S-1002,Quay 4,980.00,2026-03-24T08:30:00Z",
        "I,H-103,Scaffold lift,S-1003,Deck 2,2400.00,2026-03-25T06:00:00Z",
        "U,H-101,Air compressor,S-1003,Deck 1,1850.00,2026-03-26T12:00:00Z",
    )
    # Monday: the lift goes back to its owner. A delete says which item, and when.
    changes(
        MONDAY,
        "D,H-103,,,,,2026-03-30T09:00:00Z",
        "U,H-102,Welding container,S-1002,Deck 3,980.00,2026-03-30T10:15:00Z",
        "I,H-104,Cable reel,S-1005,Quay 4,320.00,2026-03-30T12:00:00Z",
    )
    # Tuesday: the scanner on the platform had no network since Saturday, and
    # sends now what it read then.
    changes(
        TUESDAY,
        "U,H-102,Welding container,S-1002,Deck 1,980.00,2026-03-28T14:00:00Z",
        "U,H-103,Scaffold lift,S-1003,Deck 2,2400.00,2026-03-28T14:05:00Z",
    )
    # Wednesday: the lift is hired once more.
    changes(WEDNESDAY, "I,H-103,Scaffold lift,S-1003,Quay 4,2400.00,2026-04-01T07:00:00Z")


# --------------------------------------------------------------------------
# Work permits: CSV, only the values that changed, and a register that is emptied
# --------------------------------------------------------------------------


def permits():
    def changes(day, *rows, platform="Isbre A", name=""):
        lines = ["op,permit_no,platform,area,job,people,valid_from,valid_to,status,changed_at"]
        for op, number, area, job, people, start, end, status, changed in rows:
            lines.append(",".join([op, number, platform, area, job, people, start, end, status, changed]))
        put(day, f"operations/permits/permits_{day:%Y%m%d}{name}.csv", "\n".join(lines) + "\n")

    def status(number, said, changed, people=""):
        """A change of a permit's status, which has nothing else in it."""
        return ["U", number, "", "", people, "", "", said, changed]

    changes(
        FRIDAY,
        ["I", "PTW-1041", "Process", "Change the filter of the lube oil skid", "2", "2026-03-27T06:00:00Z", "2026-03-27T18:00:00Z", "APPROVED", "2026-03-26T15:00:00Z"],
        ["I", "PTW-1042", "Drill floor", "Weld a bracket on the pipe rack", "3", "2026-03-27T07:00:00Z", "2026-03-27T15:00:00Z", "APPROVED", "2026-03-26T16:10:00Z"],
        status("PTW-1042", "ACTIVE", "2026-03-27T07:05:00Z"),
        # More people than a team should be.
        ["I", "PTW-1043", "Deck", "Lift the welding container to deck 3", "14", "2026-03-30T08:00:00Z", "2026-03-30T12:00:00Z", "REQUESTED", "2026-03-27T09:00:00Z"],
        # Somebody wrote the 29th for the 30th, so it ends before it begins.
        ["I", "PTW-1044", "Boat landing", "Paint the ladder", "2", "2026-03-30T07:00:00Z", "2026-03-29T15:00:00Z", "REQUESTED", "2026-03-27T10:30:00Z"],
    )
    changes(
        MONDAY,
        status("PTW-1042", "CLOSED", "2026-03-27T14:50:00Z"),
        status("PTW-1041", "CLOSED", "2026-03-27T17:40:00Z"),
        ["U", "PTW-1044", "Boat landing", "Paint the ladder", "2", "2026-03-30T07:00:00Z", "2026-03-30T15:00:00Z", "APPROVED", "2026-03-30T06:30:00Z"],
        status("PTW-1043", "ACTIVE", "2026-03-30T08:02:00Z"),
        ["I", "PTW-1045", "Process", "Change the seal of pump B", "3", "2026-03-31T06:00:00Z", "2026-04-01T18:00:00Z", "APPROVED", "2026-03-30T13:00:00Z"],
    )
    changes(
        TUESDAY,
        status("PTW-1043", "CLOSED", "2026-03-30T11:45:00Z"),
        status("PTW-1044", "CLOSED", "2026-03-30T14:30:00Z"),
        status("PTW-1045", "ACTIVE", "2026-03-31T06:20:00Z", people="4"),
    )
    # The other platform's file, sent to us by mistake.
    changes(
        TUESDAY,
        ["I", "PTW-1046", "Process", "Leak test of a gas line", "2", "2026-03-31T07:00:00Z", "2026-03-31T17:00:00Z", "ACTIVE", "2026-03-31T07:02:00Z"],
        platform="Isbre B",
        name="_b",
    )
    # The quarter ended at midnight in Bergen. The register is emptied, and what
    # is still open is written into the new one.
    changes(
        WEDNESDAY,
        ["T", "", "", "", "", "", "", "", "2026-03-31T22:00:00Z"],
        ["I", "PTW-1045", "Process", "Change the seal of pump B", "4", "2026-03-31T06:00:00Z", "2026-04-01T18:00:00Z", "ACTIVE", "2026-03-31T22:01:00Z"],
        ["I", "PTW-2001", "Deck", "Move the cable reel", "2", "2026-04-01T08:00:00Z", "2026-04-01T10:00:00Z", "APPROVED", "2026-04-01T05:50:00Z"],
    )


# --------------------------------------------------------------------------
# The store room: CSV, every part there is, counted every evening
# --------------------------------------------------------------------------


def stores():
    parts = {
        "SP-1001": ["Mechanical seal, pump B", "A1", 4],
        "SP-1002": ["Bearing 6310", "A1", 12],
        "SP-1003": ["Filter element, 10 micron", "A2", 30],
        "SP-1004": ["Gasket set, heat exchanger", "A3", 6],
        "SP-1005": ["Pressure transmitter, 0 to 400 bar", "B1", 2],
        "SP-1006": ["Valve actuator, XV-1101", "B2", 1],
        "SP-1007": ["Cable gland M25", "B3", 80],
        "SP-1008": ["Hydraulic oil, 20 l", "C1", 15],
    }

    def counted(delivered, evening):
        lines = ["counted_on,part_no,description,shelf,quantity"]
        for number, (description, shelf, quantity) in sorted(parts.items()):
            lines.append(f'{evening},{number},"{description}",{shelf},{quantity}')
        put(delivered, f"operations/stores/stock_{evening:%Y%m%d}.csv", "\n".join(lines) + "\n")

    saturday, sunday = MONDAY - dt.timedelta(days=2), MONDAY - dt.timedelta(days=1)
    counted(FRIDAY, FRIDAY)
    # Saturday: the last actuator is used, and an impeller comes aboard.
    del parts["SP-1006"]
    parts["SP-1003"][2] = 27
    parts["SP-1009"] = ["Impeller, pump B", "B2", 1]
    counted(MONDAY, saturday)
    # Sunday: the impeller is moved. This list gets lost on its way, until Tuesday.
    parts["SP-1009"][1] = "A1"
    counted(TUESDAY, sunday)
    # Monday: the impeller and a seal went into the pump.
    del parts["SP-1009"]
    parts["SP-1001"][2] = 3
    counted(MONDAY, MONDAY)
    # Tuesday: a coupling for the same pump, which still shakes.
    parts["SP-1010"] = ["Coupling, pump B", "A1", 1]
    parts["SP-1003"][2] = 25
    counted(TUESDAY, TUESDAY)
    # Wednesday: a new actuator comes with the supply boat.
    parts["SP-1006"] = ["Valve actuator, XV-1101", "B2", 2]
    counted(WEDNESDAY, WEDNESDAY)


# --------------------------------------------------------------------------
# Production volumes: ORC, the month so far, in versions
# --------------------------------------------------------------------------

WELLS = {"NH-21": (2310.0, 312000.0, 410.0), "NH-22": (1875.0, 268500.0, 655.0)}


def volumes():
    def table(rows, extra=()):
        fields = [
            ("well_no", pa.string()),
            ("production_day", pa.date32()),
            ("oil_sm3", pa.decimal128(12, 2)),
            ("gas_sm3", pa.decimal128(14, 2)),
            ("water_sm3", pa.decimal128(12, 2)),
            ("hours_on", pa.decimal128(4, 1)),
            ("version", pa.int32()),
            *extra,
        ]
        return pa.table({name: pa.array([row[at] for row in rows], kind) for at, (name, kind) in enumerate(fields)})

    def write(day, name, content):
        out = io.BytesIO()
        orc.write_table(content, out, compression="zlib")
        put(day, f"operations/allocation/{name}", out.getvalue())

    def cents(value, places="0.01"):
        return Decimal(str(value)).quantize(Decimal(places))

    measured = {}
    day = dt.date(2026, 3, 1)
    while day <= dt.date(2026, 3, 31):
        for well, (oil, gas, water) in WELLS.items():
            hours = 24.0 if rng.random() < 0.9 else rng.choice([18.5, 20.0, 22.5])
            share = hours / 24 * rng.uniform(0.97, 1.03)
            measured[well, day] = [cents(oil * share), cents(gas * share), cents(water * share), cents(hours, "0.1")]
        day += dt.timedelta(days=1)

    def month(until, version):
        return [(well, d, *amounts, version) for (well, d), amounts in measured.items() if d <= until]

    write(FRIDAY, "volumes_202603_v1.orc", table(month(dt.date(2026, 3, 26), 1)))
    # The allocation was run again: the gas of three days had been given to the
    # wrong well.
    for d in (12, 13, 14):
        one, two = measured["NH-21", dt.date(2026, 3, d)], measured["NH-22", dt.date(2026, 3, d)]
        one[1], two[1] = one[1] - Decimal("15250.00"), two[1] + Decimal("15250.00")
    write(MONDAY, "volumes_202603_v2.orc", table(month(dt.date(2026, 3, 29), 2)))
    write(TUESDAY, "volumes_202603_v3.orc", table(month(dt.date(2026, 3, 30), 3)))
    # On 1 April the allocation system was upgraded, and its file has a column
    # that nobody told us of.
    rows = [(*row, cents(row[3] * Decimal("0.031"))) for row in month(dt.date(2026, 3, 31), 4)]
    write(WEDNESDAY, "volumes_202603_v4.orc", table(rows, [("gas_lift_sm3", pa.decimal128(14, 2))]))


# --------------------------------------------------------------------------
# Vibration of the pumps: Parquet, a folder per day
# --------------------------------------------------------------------------


def vibration():
    def write(day, of, kind=pa.float32()):
        moments, pumps, rms, heat = [], [], [], []
        for quarter in range(96):
            moment = at(of) + dt.timedelta(minutes=15 * quarter)
            for pump, level in (("P-301A", 3.1), ("P-301B", 4.2)):
                # Pump B has shaken more and more since Saturday.
                worse = max(0, (of - dt.date(2026, 3, 27)).days) * 1.15 if pump == "P-301B" else 0
                moments.append(moment)
                pumps.append(pump)
                # Eighths: a number every width of float holds exactly.
                rms.append(round((level + worse + rng.uniform(-0.6, 0.6)) * 8) / 8)
                heat.append(round((61.5 + worse * 2 + rng.uniform(-1, 1)) * 4) / 4)
        content = pa.table(
            {
                "pump": pa.array(pumps, pa.string()),
                "measured_at": pa.array(moments, pa.timestamp("us", "UTC")),
                "rms_mm_s": pa.array(rms, kind),
                "bearing_c": pa.array(heat, pa.float32()),
            }
        )
        out = io.BytesIO()
        pq.write_table(content, out, compression="snappy")
        put(day, f"operations/vibration/year={of:%Y}/month={of:%m}/day={of:%d}/pumps.parquet", out.getvalue())

    yesterday = dt.timedelta(days=1)
    # The logger was mounted on 21 March, and its first two days were trials.
    for back in (6, 5, 4, 3, 2, 1):
        write(FRIDAY, FRIDAY - back * yesterday)
    for of in (FRIDAY, FRIDAY + yesterday, FRIDAY + 2 * yesterday):
        write(MONDAY, of)
    # New software in the logger: the level now comes as a double.
    write(TUESDAY, MONDAY, pa.float64())
    write(WEDNESDAY, TUESDAY, pa.float64())


# --------------------------------------------------------------------------
# Tank levels: CSV, a folder for each tank, whose files do not say which it is
# --------------------------------------------------------------------------


def tanks():
    # tank: when it was taken in use, its level then in millimetres, and how many
    # it rises in six hours
    gauges = {"TK-01": (FRIDAY, 9120, 85), "TK-02": (FRIDAY, 14350, -60), "TK-03": (MONDAY, 300, 240)}

    def levels(day, tank, of, wrong=0):
        since, start, rise = gauges[tank]
        lines = ["measured_at,level_m,temperature_c"]
        for quarter in range(4):
            steps = (of - since).days * 4 + quarter
            level = Decimal(start + rise * steps + wrong) / 1000
            heat = Decimal(412 - steps % 3) / 10
            lines.append(f"{of}T{quarter * 6:02}:00:00Z,{level:.3f},{heat:.1f}")
        put(day, f"operations/tanks/tank={tank}/levels_{of:%Y%m%d}.csv", "\n".join(lines) + "\n")

    for day in DAYS:
        for of in days_since(day):
            for tank, (since, _, _) in gauges.items():
                if of >= since:
                    # On Monday the gauge of TK-02 stood half a metre too high.
                    levels(day, tank, of, wrong=500 if (tank, of) == ("TK-02", MONDAY) else 0)
    # Tuesday: it has been set right, and Monday's file comes again.
    levels(TUESDAY, "TK-02", MONDAY)


def write():
    readings()
    alarms()
    equipment()
    work_orders()
    hire()
    permits()
    stores()
    volumes()
    vibration()
    tanks()
