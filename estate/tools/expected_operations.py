"""What the tables of operations must hold, worked out from the platform's files."""

import csv
import datetime as dt
import io
import json
import struct
from decimal import Decimal

import fastavro
import pyarrow.orc as orc
import pyarrow.parquet as pq

from reading import DAYS, ESTATE, money, versions

UTC = dt.timezone.utc


def moment(text):
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00")) if text else None


def said(moment):
    """A time as the checks read it: in UTC, with its zone."""
    return f"{moment.astimezone(UTC):%Y-%m-%dT%H:%M:%SZ}" if moment else None


# --------------------------------------------------------------------------
# Protobuf, read by its wire format and the field numbers of gateway.proto
# --------------------------------------------------------------------------


def fields(raw):
    """(field number, value) of a message, or ValueError where it is cut."""
    at = 0

    def varint():
        nonlocal at
        number, shift = 0, 0
        while True:
            if at >= len(raw):
                raise ValueError("cut")
            byte = raw[at]
            at += 1
            number |= (byte & 0x7F) << shift
            shift += 7
            if byte < 0x80:
                return number

    while at < len(raw):
        key = varint()
        kind = key & 7
        if kind == 0:
            yield key >> 3, varint()
            continue
        size = {1: 8, 2: None, 5: 4}[kind]
        size = varint() if size is None else size
        if at + size > len(raw):
            raise ValueError("cut")
        yield key >> 3, raw[at : at + size]
        at += size


def instant(raw):
    return dt.datetime.fromtimestamp(dict(fields(raw)).get(1, 0), UTC)


def sensor_readings(day):
    rows = []
    for contents in versions(day, "operations/gateway", r"^isbre-a/.*\.pb$").values():
        for content in reversed(contents):  # the newest version that is whole
            try:
                message = list(fields(content))
                file_rows = []
                for number, value in message:
                    if number == 4:
                        reading = dict(fields(value))
                        file_rows.append(
                            {
                                "gateway": dict(message)[1].decode(),
                                "tag": reading[1].decode(),
                                "read_at": said(instant(reading[2])),
                                "read_on": instant(reading[2]).date(),
                                "value": struct.unpack("<d", reading[3])[0],
                                "unit": reading[5].decode(),
                                "quality": ["GOOD", "UNCERTAIN", "BAD"][reading.get(4, 0)],
                            }
                        )
            except ValueError:
                continue
            rows += file_rows
            break
    return rows


# --------------------------------------------------------------------------
# Alarms, equipment and work orders
# --------------------------------------------------------------------------


def number(text):
    try:
        return Decimal(text)
    except ArithmeticError:
        return None


def alarms(day):
    rows = []
    for contents in versions(day, "operations/alarms", r"\.ndjson$").values():
        for line in contents[-1].decode("utf-8").splitlines():
            try:
                alarm = json.loads(line)
            except ValueError:
                continue
            value = number(alarm["reading"]["value"])
            rows.append(
                {
                    "alarm_no": alarm["alarmNo"],
                    "tag": alarm["tag"],
                    "raised_at": said(moment(alarm["raisedAt"])),
                    "cleared_at": said(moment(alarm["clearedAt"])),
                    "priority": alarm["priority"],
                    "reading": money(value) if value is not None else None,
                    "alarm_limit": money(number(alarm["reading"]["limit"])),
                    "loop_no": alarm["loop"],
                    "message": alarm["text"],
                    "shift": alarm.get("shift"),
                    "concat_key": f'{alarm["tag"]}/{alarm["alarmNo"]}',
                }
            )
    return rows


def register(text):
    """The lines of the equipment register, or None when it ends in a quote."""
    lines, line, value, quoted, at = [], [], "", False, 0
    while at < len(text):
        sign = text[at]
        if quoted and sign == "\\":
            at += 1
            value += text[at] if at < len(text) else ""
        elif sign == '"':
            quoted = not quoted
        elif sign == "," and not quoted:
            line, value = line + [value], ""
        elif sign == "\n" and not quoted:
            lines, line, value = lines + [line + [value]], [], ""
        else:
            value += sign
        at += 1
    if quoted:
        return None
    return [dict(zip(lines[0], each)) for each in lines[1:]]


def equipment(day):
    known = {}
    for content in (c for v in versions(day, "operations/equipment", r"\.csv$").values() for c in v):
        read = register(content.decode("utf-8"))
        if read is not None:
            known = {row["tag"]: row for row in read}
    return [dict(row, installed=dt.date.fromisoformat(row["installed"])) for row in known.values()]


def work_orders(day):
    """Each work order ever sent, as it was last; marked once it is gone."""
    kept = {}
    for _, contents in sorted(versions(day, "operations/maintenance", r"\.avro$").items()):
        rows = {row["work_order_no"]: row for row in fastavro.reader(io.BytesIO(contents[-1]))}
        there = {key: row for key, row in rows.items() if row["status"] != "CANCELLED"}
        for key, row in kept.items():
            if key not in there and row["status"] != "DONE" and row["created_on"] >= dt.date(2017, 1, 1):
                row["is_gone"] = True
        for key, row in there.items():
            kept[key] = {name: value for name, value in row.items() if name != "exported_at"} | {"is_gone": False}
    return list(kept.values())


# --------------------------------------------------------------------------
# Hired equipment
# --------------------------------------------------------------------------


def hire_changes(day):
    """Every change that has come up to a day, in the order they happened, each
    with when the register told us: at 18:00 of the day in the name of its file."""
    changes = []
    for name, contents in versions(day, "operations/hire", r"\.csv$").items():
        told = moment(dt.datetime.strptime(name[-12:-4], "%Y%m%d").isoformat() + "+00:00") + dt.timedelta(hours=18)
        for line in csv.DictReader(io.StringIO(contents[-1].decode("utf-8"))):
            changes.append(line | {"changed_at": moment(line["changed_at"]), "told_at": told})
    return sorted(changes, key=lambda change: change["changed_at"])


def hired_as(change):
    """What a change says of its item."""
    return {
        "description": change["description"],
        "supplier_no": change["supplier_no"],
        "location": change["location"],
        "day_rate": money(change["day_rate"]),
    }


def hired_items(day):
    """Each item as its last change left it. One that went back is marked and
    keeps what was known of it."""
    kept = {}
    for change in hire_changes(day):
        number, at = change["item_no"], said(change["changed_at"])
        if change["op"] == "D":
            kept[number].update(changed_at=at, is_gone=True)
        else:
            kept[number] = {"item_no": number, **hired_as(change), "changed_at": at, "is_gone": False}
    return list(kept.values())


def hired_items_history(day):
    return history_of(hire_changes(day))


def history_of(changes):
    """A row for as long as nothing changed of an item, with the time it began
    and the time it ended, none for the row that still holds."""
    kept, current = [], {}
    for change in changes:
        number, at = change["item_no"], said(change["changed_at"])
        known = current.get(number)
        now = None if change["op"] == "D" else hired_as(change)
        if known and now and all(known[name] == value for name, value in now.items()):
            continue
        if known:
            current.pop(number).update(ended_at=at, is_current=0)
        if now:
            current[number] = {"item_no": number, **now, "began_at": at, "ended_at": None, "is_current": 1}
            kept.append(current[number])
    return kept


def hired_items_known(day):
    """The history as it was known each time the register told us something: a
    row is known from the first time it is in that history until the first time
    it no longer is."""
    changes = hire_changes(day)
    kept, known = [], []
    for told in sorted({change["told_at"] for change in changes}):
        now = history_of([change for change in changes if change["told_at"] <= told])
        for row in known:
            if row["says"] not in now:
                row["until"] = told
                kept.append(row)
        known = [row for row in known if row["says"] in now]
        says = [row["says"] for row in known]
        known += [{"says": row, "since": told, "until": None} for row in now if row not in says]
    return [
        {
            **row["says"],
            "is_current": row["says"]["is_current"] if row["until"] is None else 0,
            "known_since": said(row["since"]),
            "known_until": said(row["until"]),
        }
        for row in kept + known
    ]


# --------------------------------------------------------------------------
# Work permits
# --------------------------------------------------------------------------


def permit_changes(day):
    """Every change of our own platform's permits up to a day, in the order they
    happened, with only what it says. A file of the other platform is none of
    ours, whatever is in it."""
    changes = []
    for contents in versions(day, "operations/permits", r"\.csv$").values():
        lines = list(csv.DictReader(io.StringIO(contents[-1].decode("utf-8"))))
        if any(line["platform"] != "Isbre A" for line in lines):
            continue
        for line in lines:
            says = {name: value for name, value in line.items() if value and name != "platform"}
            says["changed_at"] = moment(says["changed_at"])
            for name in ("valid_from", "valid_to"):
                if name in says:
                    says[name] = moment(says[name])
            if "people" in says:
                says["people"] = int(says["people"])
            changes.append(says)
    return sorted(changes, key=lambda change: change["changed_at"])


def ends_before_it_begins(change):
    return "valid_from" in change and "valid_to" in change and change["valid_to"] <= change["valid_from"]


PERMIT = ["permit_no", "area", "job", "people", "valid_from", "valid_to", "status", "changed_at"]


def permit(known, is_gone):
    row = {name: known.get(name) for name in PERMIT}
    return row | {"changed_at": said(row["changed_at"]), "is_gone": is_gone}


def work_permits(day):
    """Each permit with all that its changes said of it. The row that says the
    register was emptied ends every permit there is, and one that comes after
    it begins anew."""
    known, gone = {}, set()
    for change in permit_changes(day):
        if change["op"] == "T":
            for number, row in known.items():
                if number not in gone:
                    row["changed_at"] = change["changed_at"]
            gone = set(known)
        elif not ends_before_it_begins(change):
            number = change["permit_no"]
            before = {} if number in gone else known.get(number, {})
            gone.discard(number)
            known[number] = before | change
    return [permit(row, number in gone) for number, row in known.items()]


def work_permits_dropped(day):
    """The changes that were left out, as they came."""
    rows = [permit(change, False) for change in permit_changes(day) if ends_before_it_begins(change)]
    return [{name: row[name] for name in PERMIT} | {"dropped_by": "ends_after_it_begins"} for row in rows]


# --------------------------------------------------------------------------
# The store room
# --------------------------------------------------------------------------


def spare_parts(day):
    """Each part as the last list with it had it, marked where the newest list has
    it no more, with the evening it was first missed. A list that turns up after a
    newer one was read counts for nothing."""
    kept, newest = {}, ""
    for delivered in (each for each in DAYS if each <= day):
        lists = {}
        for contents in versions(delivered, "operations/stores", r"\.csv$").values():
            for line in csv.DictReader(io.StringIO(contents[-1].decode("utf-8"))):
                lists.setdefault(line["counted_on"], []).append(line)
        for evening in sorted(each for each in lists if each > newest):
            there = {line["part_no"] for line in lists[evening]}
            for number, row in kept.items():
                if number not in there and not row["is_gone"]:
                    row.update(is_gone=True, counted_on=dt.date.fromisoformat(evening))
            for line in lists[evening]:
                kept[line["part_no"]] = {
                    "part_no": line["part_no"],
                    "description": line["description"],
                    "shelf": line["shelf"],
                    "quantity": int(line["quantity"]),
                    "counted_on": dt.date.fromisoformat(evening),
                    "is_gone": False,
                }
            newest = evening
    return list(kept.values())


# --------------------------------------------------------------------------
# Production
# --------------------------------------------------------------------------

AGREED = ["well_no", "production_day", "oil_sm3", "gas_sm3", "water_sm3", "hours_on", "version"]


def production_volumes(day):
    rows = []
    for contents in versions(day, "operations/allocation", r"\.orc$").values():
        table = orc.read_table(io.BytesIO(contents[-1]))
        if table.column_names == AGREED:  # another layout is held
            rows += table.to_pylist()
    return rows


def fact_production(day):
    kept = {}
    for row in sorted(production_volumes(day), key=lambda row: row["version"]):
        key = row["well_no"], row["production_day"]
        amounts = {name: value for name, value in row.items() if name != "version"}
        if key not in kept or any(kept[key][name] != value for name, value in amounts.items()):
            kept[key] = {"date_key": int(f"{row['production_day']:%Y%m%d}"), **row}
    return list(kept.values())


# --------------------------------------------------------------------------
# Vibration, and what is made of it
# --------------------------------------------------------------------------


def vibration(day):
    rows = []
    for name, contents in versions(day, "operations/vibration", r"\.parquet$").items():
        year, month, of = (int(part.split("=")[1]) for part in name.split("/")[:3])
        if dt.date(year, month, of) >= dt.date(2026, 3, 23):
            rows += pq.ParquetFile(io.BytesIO(contents[-1])).read().to_pylist()
    return rows


def vibration_hourly(day):
    hours = {}
    for row in vibration(day):
        hours.setdefault((row["pump"], row["measured_at"].replace(minute=0)), []).append(row)
    return [
        {
            "pump": pump,
            "hour_start": said(hour),
            "rms_mean": money(sum(Decimal(row["rms_mm_s"]) for row in rows) / len(rows), "0.001"),
            "rms_max": money(max(Decimal(row["rms_mm_s"]) for row in rows), "0.001"),
            "bearing_max_c": money(max(Decimal(row["bearing_c"]) for row in rows)),
            "readings": len(rows),
        }
        for (pump, hour), rows in hours.items()
    ]


def tank_levels(day):
    """What each gauge has measured, as its file says it last. The tank is the
    name of the file's folder."""
    rows = []
    for name, contents in versions(day, "operations/tanks", r"levels_\d+\.csv$").items():
        tank = name.split("/")[0].split("=")[1]
        for line in csv.DictReader(io.StringIO(contents[-1].decode("utf-8"))):
            rows.append(
                {
                    "tank": tank,
                    "measured_at": said(moment(line["measured_at"])),
                    "level_m": money(line["level_m"], "0.001"),
                    "temperature_c": money(line["temperature_c"], "0.1"),
                }
            )
    return rows


def pump_health(day):
    """A day's rows are those of the run that loaded it: later alarms and work
    orders do not change them."""
    return [row for each in DAYS if each <= day for row in health_of(each)]


def health_of(day):
    days = {}
    for row in vibration_hourly(day):
        days.setdefault((row["pump"], row["hour_start"][:10]), []).append(row)
    whole = {key: rows for key, rows in days.items() if len(rows) == 24}
    newest = max(of for _, of in whole)
    mean = {key: sum(row["rms_mean"] for row in rows) / 24 for key, rows in whole.items()}
    rows = []
    for pump in sorted({pump for pump, _ in whole}):
        before = [value for (one, of), value in mean.items() if one == pump and of < newest]
        usual = sum(before) / len(before)
        now = mean[pump, newest]
        orders = [
            order["work_order_no"]
            for order in work_orders(day)
            if order["tag"] == pump and order["status"] in ("OPEN", "STARTED") and not order["is_gone"]
        ]
        verdict = "good"
        if now > Decimal("7.1"):
            verdict = "work order open" if orders else "needs a work order"
        elif now > Decimal("1.25") * usual:
            verdict = "watch"
        rows.append(
            {
                "health_day": dt.date.fromisoformat(newest),
                "pump": pump,
                "rms_mean": money(now),
                "rms_usual": money(usual),
                "bearing_max_c": max(row["bearing_max_c"] for row in whole[pump, newest]),
                "alarms": sum(1 for alarm in alarms(day) if alarm["tag"] == pump and alarm["raised_at"][:10] == newest),
                "work_order_no": min(orders) if orders else None,
                "verdict": verdict,
            }
        )
    return rows


def event_log(day):
    rows = [
        {
            "kind": "alarm",
            "event_no": alarm["alarm_no"],
            "tag": alarm["tag"],
            "happened_at": alarm["raised_at"],
            "what": alarm["message"],
            "still_on": alarm["cleared_at"] is None,
        }
        for alarm in alarms(day)
    ]
    for order in work_orders(day):
        if not order["is_gone"] and order["created_on"] >= dt.date(2026, 1, 1):
            rows.append(
                {
                    "kind": "work order",
                    "event_no": int(order["work_order_no"][3:].replace("-", "")),
                    "tag": order["tag"],
                    "happened_at": f"{order['created_on']}T00:00:00Z",
                    "what": order["title"],
                    "still_on": order["status"] in ("OPEN", "STARTED"),
                }
            )
    return rows


TYPES = {
    "read_at": "TIMESTAMP",
    "raised_at": "TIMESTAMP",
    "cleared_at": "TIMESTAMP",
    "hour_start": "TIMESTAMP",
    "happened_at": "TIMESTAMP",
    "changed_at": "TIMESTAMP",
    "began_at": "TIMESTAMP",
    "ended_at": "TIMESTAMP",
    "known_since": "TIMESTAMP",
    "known_until": "TIMESTAMP",
    "value": "DOUBLE",
    "reading": "DECIMAL(10,2)",
    "alarm_limit": "DECIMAL(10,2)",
    "hours": "DECIMAL(8,2)",
    "day_rate": "DECIMAL(10,2)",
    "oil_sm3": "DECIMAL(12,2)",
    "gas_sm3": "DECIMAL(14,2)",
    "water_sm3": "DECIMAL(12,2)",
    "hours_on": "DECIMAL(4,1)",
    "rms_mean": "DECIMAL(9,3)",
    "rms_max": "DECIMAL(9,3)",
    "rms_usual": "DECIMAL(9,2)",
    "bearing_max_c": "DECIMAL(9,2)",
    "measured_at": "TIMESTAMP",
    "level_m": "DECIMAL(6,3)",
    "temperature_c": "DECIMAL(4,1)",
}

TABLES = [
    ("nordhavet.bronze.sensor_readings", sensor_readings, "", {}),
    ("nordhavet.bronze.alarms", alarms, "", {"concat_key": "df_concat_key"}, ["shift"]),
    ("nordhavet.gold.dim_equipment", equipment, "", {}),
    ("nordhavet.silver.work_orders", work_orders, "", {"is_gone": "df_deleted_at IS NOT NULL"}),
    ("nordhavet.silver.hired_items", hired_items, "", {"is_gone": "df_deleted_at IS NOT NULL"}),
    (
        "nordhavet.gold.hired_items_history",
        hired_items_history,
        "",
        {
            "began_at": "df_valid_from",
            "ended_at": "CASE WHEN year(df_valid_to) < 9999 THEN df_valid_to END",
            "is_current": "df_is_current",
        },
    ),
    (
        "nordhavet.gold.hired_items_known",
        hired_items_known,
        "",
        {
            "began_at": "df_valid_from",
            "ended_at": "CASE WHEN year(df_valid_to) < 9999 THEN df_valid_to END",
            "is_current": "df_is_current",
            "known_since": "known_from",
            "known_until": "CASE WHEN year(known_to) < 9999 THEN known_to END",
        },
    ),
    ("nordhavet.silver.work_permits", work_permits, "", {"is_gone": "df_deleted_at IS NOT NULL"}),
    ("nordhavet.silver.work_permits_dropped", work_permits_dropped, "", {"dropped_by": "df_dropped_by"}),
    ("nordhavet.silver.spare_parts", spare_parts, "", {"is_gone": "df_deleted_at IS NOT NULL"}),
    ("nordhavet.bronze.production_volumes", production_volumes, "", {}),
    ("nordhavet.gold.fact_production", fact_production, "", {}),
    ("nordhavet.silver.vibration_hourly", vibration_hourly, "", {}),
    ("nordhavet.bronze.tank_levels", tank_levels, "", {}),
    ("nordhavet.gold.event_log", event_log, "", {}),
    ("nordhavet.gold.pump_health", pump_health, "", {}),
]
