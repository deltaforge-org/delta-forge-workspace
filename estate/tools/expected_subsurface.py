"""What the tables of drilling, seismic, reservoir, licences and ground must
hold, worked out from the delivered files. The files are read with the
libraries of their trades and with Python, never with DeltaForge, and where a
pipeline has a formula this has another way to the same number."""

import csv
import datetime as dt
import io
import math
import re
import statistics
import xml.etree.ElementTree as ET
import zipfile
from collections import defaultdict
from decimal import Decimal

import dlisio
import resfo
import segyio
import shapefile
from shapely.geometry import Point, shape

import expected_operations as operations
import expected_wells as wells
from reading import DAYS, ESTATE, money, versions


def places(value, digits=2):
    return money(repr(round(value, 9)), f"0.{'0' * (digits - 1)}1" if digits else "1")


def newest_of_each(day, below, pattern):
    """The newest file of each folder: (folder, name, content)."""
    newest = {}
    for each in [each for each in DAYS if each <= day]:
        root = ESTATE / "deliveries" / each / below
        for path in sorted(root.rglob("*")) if root.is_dir() else []:
            if path.is_file() and re.search(pattern, path.name):
                newest[path.relative_to(root).parent.as_posix()] = (path.name, path.read_bytes())
    return [(folder, name, content) for folder, (name, content) in sorted(newest.items())]


# --------------------------------------------------------------------------
# Drilling
# --------------------------------------------------------------------------


def surveys(day):
    """Each well's newest survey: {well: (file, [(station, md, inc, azi)])}."""
    space = {"w": "http://www.witsml.org/schemas/1series"}
    found = {}
    for well, name, content in newest_of_each(day, "drilling/surveys", r"\.xml$"):
        rows = []
        for station in ET.fromstring(content).iterfind(".//w:trajectoryStation", space):
            value = lambda tag: float(station.findtext(f"w:{tag}", namespaces=space))
            rows.append((int(station.get("uid").rsplit("-", 1)[1]), value("md"), value("incl"), value("azi")))
        found[well] = name, rows
    return found


def direction(inclination, azimuth):
    """Where the hole points: north, east, down."""
    i, a = math.radians(inclination), math.radians(azimuth)
    return (math.sin(i) * math.cos(a), math.sin(i) * math.sin(a), math.cos(i))


def between(first, second):
    """The angle between two directions."""
    cross = (
        first[1] * second[2] - first[2] * second[1],
        first[2] * second[0] - first[0] * second[2],
        first[0] * second[1] - first[1] * second[0],
    )
    return math.atan2(math.hypot(*cross), sum(a * b for a, b in zip(first, second)))


def along(first, second, length, steps=64):
    """How far one comes along a hole that turns evenly from one direction to
    another: the directions between them added up (Simpson), which is the arc
    the minimum curvature formulas give in one step."""
    angle = between(first, second)

    def at(part):
        if angle < 1e-12:
            return first
        a, b = math.sin((1 - part) * angle) / math.sin(angle), math.sin(part * angle) / math.sin(angle)
        return tuple(a * x + b * y for x, y in zip(first, second))

    total = [0.0, 0.0, 0.0]
    for step in range(steps + 1):
        weight = 1 if step in (0, steps) else 4 if step % 2 else 2
        for axis, part in enumerate(at(step / steps)):
            total[axis] += weight * part
    return [length * part / (3 * steps) for part in total]


def slots(_day=None):
    with open(ESTATE / "rules/masters/slots.csv", encoding="utf-8", newline="") as file:
        return [
            {"well": row["WELL"], "slot": row["SLOT"] or None, "east_m": places(float(row["EAST_M"])), "north_m": places(float(row["NORTH_M"]))}
            for row in csv.DictReader(file)
        ]


def paths(day):
    """{well: [(station, md, inc, azi, north, east, tvd, dogleg)]}, unrounded."""
    found, start = {}, {row["well"]: (float(row["north_m"]), float(row["east_m"]), 0.0) for row in slots()}
    for well, (_, rows) in surveys(day).items():
        position, before, path = list(start[well]), None, []
        for number, md, inclination, azimuth in rows:
            now, dogleg = direction(inclination, azimuth), 0.0
            if before:
                length = md - before[0]
                position = [a + b for a, b in zip(position, along(before[1], now, length))]
                dogleg = math.degrees(between(before[1], now)) * 30 / length
            path.append((number, md, inclination, azimuth, *position, dogleg))
            before = md, now
        found[well] = path
    return found


def kelly_bushings():
    return {row["well_name"]: float(row["kb_m"]) for row in wells.dim_well(None)}


def well_path(day):
    heights, rows = kelly_bushings(), []
    for well, path in paths(day).items():
        for number, md, inclination, azimuth, north, east, tvd, dogleg in path:
            rows.append(
                {
                    "well": well,
                    "station_no": number,
                    "md_m": places(md),
                    "inclination_deg": places(inclination),
                    "azimuth_deg": places(azimuth),
                    "tvd_m": places(tvd),
                    "tvdss_m": places(tvd - heights[well]) if well in heights else None,
                    "east_m": places(east),
                    "north_m": places(north),
                    "dogleg_deg_30m": places(dogleg),
                }
            )
    return rows


def closest_approach(day):
    """For each well and each other well, the station of the first that comes
    nearest to the other's path. The first 600 metres go straight down from the
    platform, side by side as they were meant to, and do not count."""
    rows, every = [], paths(day)
    for well, path in every.items():
        for other, others in every.items():
            if other == well:
                continue
            line = PathInSpace([(p[4], p[5], p[6]) for p in others])
            near = [(line.distance((p[4], p[5], p[6])), p[0], p[1]) for p in path if p[1] >= 600]
            distance, number, md = min(near)
            rows.append({"well": well, "other_well": other, "distance_m": places(distance), "md_m": places(md)})
    return rows


class PathInSpace:
    """A path in space, straight between its points."""

    def __init__(self, points):
        self.pieces = list(zip(points, points[1:]))

    def distance(self, point):
        nearest = math.inf
        for start, end in self.pieces:
            run = [b - a for a, b in zip(start, end)]
            part = sum((p - a) * r for p, a, r in zip(point, start, run)) / sum(r * r for r in run)
            part = min(1.0, max(0.0, part))
            nearest = min(nearest, math.dist(point, [a + part * r for a, r in zip(start, run)]))
        return nearest


# --------------------------------------------------------------------------
# Logs against their recordings, and the sand they show
# --------------------------------------------------------------------------


def recordings(day):
    """{(field, wellbore, run): (curves by depth, tools, remarks)}, with dlisio."""
    found = {}
    for folder, _, content in newest_of_each(day, "wells/recordings", r"\.dlis$"):
        path = ESTATE / "tools" / "__pycache__" / "reading.dlis"
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(content)
        with dlisio.dlis.load(str(path)) as (file, *_):
            curves = file.frames[0].curves()
            tools = [(tool.name, tool.description, tool.parts[0].serial_number) for tool in file.tools]
            rows = {round(float(row["TDEP"]), 4): {name: float(row[name]) for name in ("GR", "RHOB", "TENS")} for row in curves}
        path.unlink()
        found[tuple(folder.split("/"))] = rows, tools
    return found


def recording_tools(day):
    return [
        {"wellbore": wellbore, "run": run, "equipment": f"{name}-{serial}", "serial_number": serial}
        for (_, wellbore, run), (_, tools) in recordings(day).items()
        for name, _, serial in tools
    ]


def log_check(day):
    """Where a log and the recording it was made from do not say the same."""
    rows, recorded = [], recordings(day)
    for place, (_, name, text, _) in wells.loaded(day).items():
        if place not in recorded:
            continue
        curves, readings = wells.read(text)[1:]
        for curve, limit in (("gr", 0.5), ("rhob", 0.005)):
            differences = []
            for reading in readings:
                values = dict(zip(curves, reading))
                there = recorded[place][0].get(round(float(values["dept"]), 4))
                if there and values[curve] is not None:
                    differences.append((abs(float(values[curve]) - there[curve.upper()]), float(values["dept"])))
            off = [one for one in differences if one[0] > limit]
            largest = max(differences)[0]
            rows.append(
                {
                    "wellbore": place[1],
                    "run": place[2],
                    "file_name": name,
                    "curve": curve.upper(),
                    "depths": len(differences),
                    "depths_off": len(off),
                    "largest_difference": places(largest, 3),
                    "first_off_m": places(min(depth for _, depth in off)) if off else None,
                    "last_off_m": places(max(depth for _, depth in off)) if off else None,
                }
            )
    return rows


def stuck_tools(day):
    """The stretches where the cable pulled more than 3 kN over its usual pull."""
    rows = []
    for (_, wellbore, run), (readings, _) in recordings(day).items():
        usual = statistics.median(value["TENS"] for value in readings.values())
        held = [depth for depth, value in readings.items() if value["TENS"] > usual + 3]
        if held:
            rows.append(
                {
                    "wellbore": wellbore,
                    "run": run,
                    "from_m": places(min(held)),
                    "to_m": places(max(held)),
                    "highest_pull_kn": places(max(readings[depth]["TENS"] for depth in held)),
                }
            )
    return rows


def vertical(path, md):
    """True vertical depth at a measured depth, straight between stations."""
    for first, second in zip(path, path[1:]):
        if first[1] <= md < second[1]:
            part = (md - first[1]) / (second[1] - first[1])
            return first[6] + part * (second[6] - first[6]), (second[6] - first[6]) / (second[1] - first[1])
    raise ValueError(f"no survey at {md}")


def net_sand(day, clean=25.0, shale=120.0, most_shale=0.40, least_porosity=0.12):
    rows, every, stuck = [], paths(day), {(row["wellbore"], row["run"]): row for row in stuck_tools(day)}
    for (field, wellbore, run), (_, name, text, _) in wells.loaded(day).items():
        curves, readings = wells.read(text)[1:]
        gross = net = pores = 0.0
        held = stuck.get((wellbore, run))
        for reading in readings:
            values = dict(zip(curves, reading))
            depth = float(values["dept"])
            if held and float(held["from_m"]) <= depth <= float(held["to_m"]):
                continue
            thickness = 0.5 * vertical(every[wellbore], depth)[1]
            index = min(1.0, max(0.0, (float(values["gr"]) - clean) / (shale - clean)))
            shaliness = 0.083 * (2 ** (3.7 * index) - 1)
            porosity = (2.65 - float(values["rhob"])) / (2.65 - 1.0)
            gross += thickness
            if shaliness <= most_shale and porosity >= least_porosity:
                net += thickness
                pores += thickness * porosity
        rows.append(
            {
                "field": field,
                "wellbore": wellbore,
                "run": run,
                "file_name": name,
                "gross_m": places(gross),
                "net_m": places(net),
                "net_to_gross": places(net / gross, 3),
                "porosity": places(pores / net, 3),
            }
        )
    return rows


# --------------------------------------------------------------------------
# The reservoir: maps, volumes and the forecast
# --------------------------------------------------------------------------


def grid(content):
    """A ZMAP+ grid as {(x, y): depth}: columns from the west, each from the
    north down."""
    body, header = [], []
    lines = [line for line in content.decode().splitlines() if not line.startswith("!")]
    marks = [at for at, line in enumerate(lines) if line.startswith("@")]
    header, body = lines[marks[0] + 1 : marks[1]], lines[marks[1] + 1 :]
    rows, columns, west, east, south, north = [float(value) for value in header[1].split(",")]
    values = [float(line[at : at + 15]) for line in body for at in range(0, len(line), 15)]
    found = {}
    for at, value in enumerate(values):
        column, row = divmod(at, int(rows))
        if value < 1e29:
            x = west + column * (east - west) / (columns - 1)
            found[x, north - row * (north - south) / (rows - 1)] = value
    return found


def oil_in_place(day, contact=1420.0, water=0.25, formation_factor=1.32):
    rows, seen = {}, [each for each in DAYS if each <= day]
    for each in seen:
        maps = {folder: (name, grid(content)) for folder, name, content in newest_of_each(each, "subsurface/maps", r"\.zmap$")}
        name, tops = maps["top"]
        bases = maps["base"][1]
        rock = sum(max(0.0, min(bases[at], contact) - depth) for at, depth in tops.items()) * 100.0 * 100.0
        sand = net_sand(each)
        gross = sum(float(row["gross_m"]) for row in sand)
        net = sum(float(row["net_m"]) for row in sand)
        porosity = sum(float(row["net_m"]) * float(row["porosity"]) for row in sand) / net
        rows[name] = {
            "map_file": name,
            "contact_m": places(contact),
            "crest_m": places(min(tops.values())),
            "rock_million_m3": places(rock / 1e6, 3),
            "net_to_gross": places(net / gross, 4),
            "porosity": places(porosity, 4),
            "oil_million_sm3": places(rock * net / gross * porosity * (1 - water) / formation_factor / 1e6, 3),
        }
    return list(rows.values())


def simulations(day):
    """{run: (the day it starts on, [{(keyword, well): value}])}"""
    found = {}
    for each in [each for each in DAYS if each <= day]:
        below = ESTATE / "deliveries" / each / "subsurface/simulation"
        for path in sorted(below.glob("*/*.SMSPEC")) if below.is_dir() else []:
            spec = {name.strip(): values for name, values in resfo.read(path)}
            names = [(word.decode().strip(), well.decode().strip(" :+")) for word, well in zip(spec["KEYWORDS"], spec["WGNAMES"])]
            steps = [values for name, values in resfo.read(path.with_suffix(".UNSMRY")) if name.strip() == "PARAMS"]
            start = dt.date(*(int(part) for part in reversed(spec["STARTDAT"][:3])))
            found[path.stem] = start, [dict(zip(names, map(float, values))) for values in steps]
    return found


def forecast_check(day):
    made, rows = defaultdict(dict), []
    for row in operations.fact_production(day):
        made[row["well_no"]][row["production_day"]] = row["oil_sm3"]
    for run, (start, steps) in simulations(day).items():
        for well, of_well in made.items():
            forecast = {start + dt.timedelta(days=round(step["TIME", ""])): step["WOPR", well] for step in steps}
            both = [each for each in forecast if each in of_well]
            expected, came = math.fsum(forecast[each] for each in both), float(sum(of_well[each] for each in both))
            off = 100 * (expected / came - 1)
            rows.append(
                {
                    "run": run,
                    "well": well,
                    "days": len(both),
                    "forecast_sm3": places(expected, 1),
                    "made_sm3": places(came, 1),
                    "off_percent": places(off),
                    "verdict": "good" if abs(off) <= 3 else "too high" if off > 0 else "too low",
                }
            )
    return rows


# --------------------------------------------------------------------------
# Seismic
# --------------------------------------------------------------------------


def navigation(day):
    """{(line, shot): (easting, northing, water depth)} from the P1/90 file."""
    found = {}
    for contents in versions(day, "subsurface/seismic/navigation", r"\.p190$").values():
        for line in contents[-1].decode().splitlines():
            if line.startswith("S"):
                found[line[1:13].strip(), int(line[19:25])] = float(line[46:55]), float(line[55:64]), float(line[64:70])
    return found


def seismic_lines(day):
    """{line: [(shot, x, y, samples)]} with segyio, from the newest of each."""
    found = {}
    path = ESTATE / "tools" / "__pycache__" / "reading.sgy"
    for name, contents in versions(day, "subsurface/seismic/lines", r"\.sgy$").items():
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(contents[-1])
        with segyio.open(str(path), ignore_geometry=True) as file:
            field = segyio.TraceField
            found[name.removesuffix(".sgy")] = [
                (header[field.EnergySourcePoint], header[field.SourceX] / 10, header[field.SourceY] / 10, file.trace[at].astype(float))
                for at, header in enumerate(file.header)
            ]
        path.unlink()
    return found


def line_check(day):
    rows, positions = [], navigation(day)
    for line, traces in seismic_lines(day).items():
        away = [math.dist((x, y), positions[line, shot][:2]) for shot, x, y, _ in traces]
        strength = [math.sqrt(sum(samples**2) / len(samples)) for *_, samples in traces]
        dead = [shot for (shot, *_), value in zip(traces, strength) if value == 0]
        rows.append(
            {
                "line": line,
                "traces": len(traces),
                "without_position": sum(1 for shot, *_ in traces if (line, shot) not in positions),
                "furthest_m": places(max(away)),
                "dead_traces": len(dead),
                "first_dead_shot": min(dead) if dead else None,
                "mean_amplitude": places(statistics.mean(value for value in strength if value), 1),
                "verdict": "moved" if max(away) > 5 else "dead traces" if dead else "good",
            }
        )
    return rows


# --------------------------------------------------------------------------
# Licences
# --------------------------------------------------------------------------


def licence_map(day):
    """The authority's newest map, with pyshp: [(attributes, polygon)]."""
    [(_, _, content)] = newest_of_each(day, "subsurface/licences", r"\.zip$")
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        parts = {suffix: io.BytesIO(archive.read(f"licences.{suffix}")) for suffix in ("shp", "shx", "dbf")}
    reader = shapefile.Reader(**parts, encoding="utf-8")
    return [(one.record.as_dict(), shape(one.shape.__geo_interface__)) for one in reader.shapeRecords()]


def licences(day):
    return [
        {"licence": row["LICENCE"], "holder": row["HOLDER"], "valid_to": f"{row['VALID_TO']:%Y%m%d}", "area_km2": places(float(row["AREA_KM2"]), 3)}
        for row, _ in licence_map(day)
    ]


def well_licence(day):
    """Through whose licences each well goes, and from which depth to which."""
    rows = {}
    for well, path in paths(day).items():
        for _, md, _, _, north, east, *_ in path:
            for row, area in licence_map(day):
                if area.contains(Point(east, north)):
                    key = well, row["LICENCE"]
                    first, last = rows.get(key, (row["HOLDER"], md, md))[1:]
                    rows[key] = row["HOLDER"], min(first, md), max(last, md)
    return [
        {"well": well, "licence": licence, "holder": holder, "from_md_m": places(first), "to_md_m": places(last)}
        for (well, licence), (holder, first, last) in rows.items()
    ]


# --------------------------------------------------------------------------
# Ground
# --------------------------------------------------------------------------


def groups(content):
    """The groups of an AGS4 file, each a list of rows."""
    found, name, headings = {}, None, []
    for line in csv.reader(io.StringIO(content.decode("utf-8"))):
        if not line:
            continue
        kind, *values = line
        if kind == "GROUP":
            name = values[0]
            found[name] = []
        elif kind == "HEADING":
            headings = values
        elif kind == "DATA":
            found[name].append(dict(zip(headings, values)))
    return found


def ground_findings(day):
    """The issues with a cone resistance that no ground gives."""
    return [
        {"file_name": name, "severity": "error", "rule_id": "nordhavet_ground.cone.believable"}
        for name, contents in versions(day, "subsurface/ground/anchors", r"\.ags$").items()
        if max(float(row["SCPT_RES"]) for row in groups(contents[-1])["SCPT"]) > 100
    ]


def good_issue(day):
    """The newest issue whose cone resistances can be: below 100 MPa."""
    good = None
    for each in [each for each in DAYS if each <= day]:
        below = ESTATE / "deliveries" / each / "subsurface/ground"
        for path in sorted(below.rglob("*.ags")) if below.is_dir() else []:
            read = groups(path.read_bytes())
            if max(float(row["SCPT_RES"]) for row in read["SCPT"]) < 100:
                good = path.name, read
    return good


def ground_strength(day, cone_factor=17.0):
    """The strength of each layer of clay under each anchor: a line through the
    readings, without the stones."""
    _, read = good_issue(day)
    layers = defaultdict(list)
    for row in read["GEOL"]:
        layers[row["LOCA_ID"]].append((float(row["GEOL_TOP"]), float(row["GEOL_BASE"]), row["GEOL_LEG"], float(row["GEOL_BWGT"])))
    rows = []
    for place, of_place in layers.items():
        for top, base, legend, _ in of_place:
            if legend != "CLAY":
                continue
            points = []
            for row in read["SCPT"]:
                depth = float(row["SCPT_DPTH"])
                if row["LOCA_ID"] == place and top <= depth < base:
                    weight = sum((min(depth, b) - t) * w for t, b, _, w in of_place if t < depth)
                    points.append((depth, (float(row["SCPT_RES"]) * 1000 - weight) / cone_factor, float(row["SCPT_RES"])))
            middle = statistics.median(resistance for *_, resistance in points)
            kept = [(depth, strength) for depth, strength, resistance in points if resistance <= 3 * middle]
            line = statistics.linear_regression([d for d, _ in kept], [s for _, s in kept])
            rows.append(
                {
                    "place": place,
                    "top_m": places(top),
                    "base_m": places(base),
                    "readings": len(points),
                    "stones": len(points) - len(kept),
                    "strength_top_kpa": places(line.intercept + line.slope * top, 1),
                    "strength_base_kpa": places(line.intercept + line.slope * base, 1),
                    "weakest_kpa": places(min(s for _, s in kept), 1),
                }
            )
    return rows


# --------------------------------------------------------------------------
# What is held to what: see CHECKS in expected.py
# --------------------------------------------------------------------------

METRES = ["md_m", "tvd_m", "tvdss_m", "distance_m", "first_off_m", "last_off_m", "from_m", "to_m", "gross_m", "net_m",
          "contact_m", "crest_m", "furthest_m", "from_md_m", "to_md_m"]
TYPES = {
    **dict.fromkeys(METRES, "DECIMAL(9,2)"),
    "east_m": "DECIMAL(10,2)",
    "north_m": "DECIMAL(10,2)",
    "inclination_deg": "DECIMAL(9,2)",
    "azimuth_deg": "DECIMAL(9,2)",
    "dogleg_deg_30m": "DECIMAL(9,2)",
    "highest_pull_kn": "DECIMAL(9,2)",
    "largest_difference": "DECIMAL(9,3)",
    "net_to_gross": "DECIMAL(6,4)",
    "porosity": "DECIMAL(6,4)",
    "rock_million_m3": "DECIMAL(12,3)",
    "oil_million_sm3": "DECIMAL(12,3)",
    "forecast_sm3": "DECIMAL(12,1)",
    "made_sm3": "DECIMAL(12,1)",
    "off_percent": "DECIMAL(6,2)",
    "mean_amplitude": "DECIMAL(9,1)",
    "area_km2": "DECIMAL(10,3)",
    "strength_top_kpa": "DECIMAL(9,1)",
    "strength_base_kpa": "DECIMAL(9,1)",
    "weakest_kpa": "DECIMAL(9,1)",
}

FILE_NAME = {"file_name": r"split_part(replace(file_path, '\', '/'), '/', -1)"}
# well_path keeps what the calculation gives; it is held to it by the centimetre.
ROUNDED = ["md_m", "inclination_deg", "azimuth_deg", "tvd_m", "tvdss_m", "east_m", "north_m", "dogleg_deg_30m"]

TABLES = {
    "drilling": [
        ("nordhavet.gold.slots", slots, "", {}),
        ("nordhavet.gold.well_path", well_path, "", {name: f"CAST({name} AS {TYPES[name]})" for name in ROUNDED}),
        ("nordhavet.gold.closest_approach", closest_approach, "", {}),
    ],
    "wells": [
        ("nordhavet.bronze.recording_tools", recording_tools, "", {"equipment": "object_name"}),
        ("nordhavet.gold.log_check", log_check, "", {}),
        ("nordhavet.gold.stuck_tools", stuck_tools, "", {}),
        ("nordhavet.gold.net_sand", net_sand, "", {}),
    ],
    "reservoir": [
        ("nordhavet.gold.oil_in_place", oil_in_place, "", {}),
        ("nordhavet.gold.forecast_check", forecast_check, "", {}),
    ],
    "seismic": [
        ("nordhavet.gold.line_check", line_check, "", {}),
    ],
    "licences": [
        ("nordhavet.bronze.licences", licences, "", {}),
        ("nordhavet.gold.well_licence", well_licence, "", {}),
    ],
    "ground": [
        ("nordhavet.qc.ground_findings", ground_findings, "outcome = 'fail'", FILE_NAME),
        ("nordhavet.gold.ground_strength", ground_strength, "", {}),
    ],
}
