"""What the geologists, the geophysicists, the simulator, the licensing authority
and a ground investigation contractor deliver, in the formats of their trades."""

import datetime as dt
import io
import math
import random
import struct
import tempfile
import zipfile
from pathlib import Path

import numpy as np
import resfo
import segyio
import shapefile
from dliswriter import DLISFile, enums

import wells
from common import FRIDAY, MONDAY, TUESDAY, WEDNESDAY, put

# Where the platform stands: UTM zone 31 north, ED50, in metres.
EAST, NORTH = 512_000.0, 6_500_000.0


# --------------------------------------------------------------------------
# Depth maps from the interpretation: ZMAP+ grids, in metres below sea level
# --------------------------------------------------------------------------

NODES, SPACING, NONE = 33, 100.0, 1e30
HALF = (NODES - 1) / 2 * SPACING


def top(x, y, after_nh24):
    """The top of the reservoir, a dome a little north of the platform. When
    NH-24 was logged it was found deeper in the west than was believed."""
    depth = 1318.0 + 5.6e-5 * (x * x * 0.85 + (y - 60.0) ** 2)
    return depth + (max(0.0, -x) * 0.012 if after_nh24 else 0.0)


def zmap(name, surface):
    """Nodes column by column from the west, each from the north down. Nodes
    outside the mapped circle are written with the null value."""
    west, south = EAST - HALF, NORTH - HALF
    lines = [
        "!",
        f"! {name}, depth in metres below mean sea level",
        "!",
        f"@{name}, GRID, 5",
        "15, 1.0E+30, , 4, 1",
        f"{NODES}, {NODES}, {west:.1f}, {west + 2 * HALF:.1f}, {south:.1f}, {south + 2 * HALF:.1f}",
        "0.0, 0.0, 0.0",
        "@",
    ]
    for column in range(NODES):
        x = column * SPACING - HALF
        values = []
        for row in range(NODES):
            y = HALF - row * SPACING
            values.append(f"{surface(x, y):15.4f}" if math.hypot(x, y) <= HALF else f"{NONE:15.7E}")
        lines += ["".join(values[at : at + 5]) for at in range(0, NODES, 5)]
    return "\n".join(lines) + "\n"


def maps():
    thickness = lambda x, y: 62.0 - 0.006 * math.hypot(x, y)
    first = lambda x, y: top(x, y, False)
    second = lambda x, y: top(x, y, True)
    put(FRIDAY, "subsurface/maps/top/top_isbre_2025.zmap", zmap("TOP_ISBRE", first))
    put(FRIDAY, "subsurface/maps/base/base_isbre_2025.zmap", zmap("BASE_ISBRE", lambda x, y: first(x, y) + thickness(x, y)))
    put(TUESDAY, "subsurface/maps/top/top_isbre_2026.zmap", zmap("TOP_ISBRE", second))
    put(TUESDAY, "subsurface/maps/base/base_isbre_2026.zmap", zmap("BASE_ISBRE", lambda x, y: second(x, y) + thickness(x, y)))


# --------------------------------------------------------------------------
# The simulator's forecast: an ECLIPSE summary, the names in one file and the
# numbers in another
# --------------------------------------------------------------------------


def forecast(start, days, oil, water_share):
    """What each well makes a day by the model: `oil` on the first day, less
    each day, and the water that comes with it."""
    names = ["TIME", "FOPR", *["WOPR"] * len(oil), *["WWPR"] * len(oil), *["WOPT"] * len(oil)]
    groups = ["", "FIELD", *list(oil) * 3]
    units = ["DAYS", "SM3/DAY", *["SM3/DAY"] * 2 * len(oil), *["SM3"] * len(oil)]
    pad = lambda texts: np.array([f"{text:<8}" for text in texts], dtype="S8")
    spec = [
        ("INTEHEAD", np.array([1, 100], dtype=np.int32)),
        ("RESTART ", pad([""] * 9)),
        ("DIMENS  ", np.array([len(names), 20, 20, 10, 0, -1], dtype=np.int32)),
        ("KEYWORDS", pad(names)),
        ("WGNAMES ", pad([group or ":+:+:+:+" for group in groups])),
        ("NUMS    ", np.zeros(len(names), dtype=np.int32)),
        ("UNITS   ", pad(units)),
        ("STARTDAT", np.array([start.day, start.month, start.year, 0, 0, 0], dtype=np.int32)),
    ]
    steps, made = [], {well: 0.0 for well in oil}
    for day in range(1, days + 1):
        rate = {well: first * math.exp(-0.0021 * (day - 1)) for well, first in oil.items()}
        for well in made:
            made[well] += rate[well]
        water = [rate[well] * share * (1 + 0.004 * day) for well, share in water_share.items()]
        values = [float(day), sum(rate.values()), *rate.values(), *water, *made.values()]
        steps += [
            *([("SEQHDR  ", np.array([day // 10], dtype=np.int32))] if day % 10 == 1 else []),
            ("MINISTEP", np.array([day - 1], dtype=np.int32)),
            ("PARAMS  ", np.array(values, dtype=np.float32)),
        ]
    return written(spec), written(steps)


def written(arrays):
    out = io.BytesIO()
    resfo.write(out, arrays)
    return out.getvalue()


def simulation():
    share = {"NH-21": 0.177, "NH-22": 0.35}
    runs = [
        (FRIDAY, "ISBRE_HM07", {"NH-21": 2350.0, "NH-22": 2085.0}),
        # The engineer has matched the model to the wells once more: NH-22 gives less.
        (TUESDAY, "ISBRE_HM08", {"NH-21": 2362.0, "NH-22": 1922.0}),
    ]
    for day, name, oil in runs:
        spec, steps = forecast(dt.date(2026, 2, 28), 92, oil, share)
        put(day, f"subsurface/simulation/{name}/{name}.SMSPEC", spec)
        put(day, f"subsurface/simulation/{name}/{name}.UNSMRY", steps)


# --------------------------------------------------------------------------
# A seismic survey over the platform: SEG-Y lines and their navigation, P1/90
# --------------------------------------------------------------------------

LINES = {  # first shot, east and north from the platform, heading in degrees
    "NH26-101": (-900.0, -300.0, 90.0),
    "NH26-102": (-900.0, 0.0, 90.0),
    "NH26-103": (-900.0, 300.0, 90.0),
    "NH26-201": (0.0, -900.0, 0.0),
}
SHOTS, SHOT_SPACING, SAMPLES, INTERVAL = 73, 25.0, 200, 2000


def shots(line):
    """(shot point, easting, northing, water depth) along a line."""
    east, north, heading = LINES[line]
    rng = random.Random(line)
    for number in range(SHOTS):
        along, across = number * SHOT_SPACING, rng.uniform(-1.8, 1.8)
        turn = math.radians(heading)
        x = EAST + east + along * math.sin(turn) + across * math.cos(turn)
        y = NORTH + north + along * math.cos(turn) - across * math.sin(turn)
        yield 1001 + number, round(x, 1), round(y, 1), round(118.0 + 4.0 * math.sin(along / 400.0), 1)


def latitude_longitude(east, north):
    """The point on the globe, from UTM zone 31 north on the ellipsoid of 1924."""
    a, f, k0 = 6378388.0, 1 / 297.0, 0.9996
    e2 = f * (2 - f)
    ep2, m = e2 / (1 - e2), north / k0
    mu = m / (a * (1 - e2 / 4 - 3 * e2**2 / 64 - 5 * e2**3 / 256))
    e1 = (1 - math.sqrt(1 - e2)) / (1 + math.sqrt(1 - e2))
    phi = mu + (3 * e1 / 2 - 27 * e1**3 / 32) * math.sin(2 * mu) + (21 * e1**2 / 16 - 55 * e1**4 / 32) * math.sin(4 * mu)
    phi += 151 * e1**3 / 96 * math.sin(6 * mu)
    c, t = ep2 * math.cos(phi) ** 2, math.tan(phi) ** 2
    n = a / math.sqrt(1 - e2 * math.sin(phi) ** 2)
    r = a * (1 - e2) / (1 - e2 * math.sin(phi) ** 2) ** 1.5
    d = (east - 500_000.0) / (n * k0)
    lat = phi - n * math.tan(phi) / r * (d**2 / 2 - (5 + 3 * t + 10 * c - 4 * c**2 - 9 * ep2) * d**4 / 24)
    lon = (d - (1 + 2 * t + c) * d**3 / 6) / math.cos(phi)
    return math.degrees(lat), 3.0 + math.degrees(lon)


def in_degrees(value, wide):
    """DDMMSS.ss and its hemisphere, as P1/90 writes an angle."""
    hundredths = round(abs(value) * 360_000)
    degrees, rest = divmod(hundredths, 360_000)
    minutes, rest = divmod(rest, 6_000)
    sign = ("N" if value >= 0 else "S") if wide == 2 else ("E" if value >= 0 else "W")
    return f"{degrees:{wide}d}{minutes:02d}{rest / 100:05.2f}{sign}"


def navigation():
    """A P1/90 file of every line, one source position a shot, 80 characters."""
    head = [
        ("H0100 SURVEY AREA", "ISBRE, NORTH SEA"),
        ("H0101 GENERAL SURVEY DETAILS", "2D HIGH RESOLUTION SITE SURVEY"),
        ("H0102 VESSEL DETAILS", "NORDSTJERNEN               1"),
        ("H0103 SOURCE DETAILS", "4X40 CU.IN. SLEEVE GUNS    1   1"),
        ("H0200 SURVEY DATE", "20260318 TO 20260320"),
        ("H0201 TAPE DATE (D.M.Y)", "26.03.2026"),
        ("H0202 TAPE VERSION IDENTIFIER", "UKOOA P1/90"),
        ("H0300 CLIENT", "NORDHAVET ENERGY"),
        ("H0400 GEOPHYSICAL CONTRACTOR", "POLAR SEISMIC"),
        ("H1400 GEODETIC DATUM SURVEYED", "ED50        INTERN.1924 6378388.000 297.0000000"),
        ("H1500 GEODETIC DATUM POST", "ED50        INTERN.1924 6378388.000 297.0000000"),
        ("H1800 PROJECTION CODE", "001 U.T.M. NORTHERN HEMISPHERE"),
        ("H1900 PROJECTION ZONE", "31 NORTHERN HEMISPHERE"),
        ("H2000 GRID UNITS", "1INTERNATIONAL METRES   1.000000000000"),
        ("H2001 HEIGHT UNITS", "1INTERNATIONAL METRES   1.000000000000"),
        ("H2002 ANGULAR UNITS", "1DEGREES"),
        ("H2200 CENTRAL MERIDIAN", "  3 0 0.000E"),
    ]
    lines = [f"{name:<32}{value}".ljust(80) for name, value in head]
    for at, line in enumerate(LINES):
        for number, (shot, x, y, water) in enumerate(shots(line)):
            lat, lon = latitude_longitude(x, y)
            moment = dt.datetime(2026, 3, 18 + at, 8, 0, 0) + dt.timedelta(seconds=11 * number)
            lines.append(
                f"S{line:<12}{'':3}1{'1':<1}{'':1}{shot:>6}{in_degrees(lat, 2)}{in_degrees(lon, 3)}"
                f"{x:9.1f}{y:9.1f}{water:6.1f}{moment:%j%H%M%S} "
            )
    lines.append("EOF".ljust(80))
    assert all(len(line) == 80 for line in lines), [line for line in lines if len(line) != 80][:2]
    return "\r\n".join(lines) + "\r\n"


def seismic_line(line, moved=0.0, dead=()):
    """A line as SEG-Y: a trace a shot, its header saying where it was shot."""
    rng = np.random.default_rng(int(line[-3:]))
    settings = segyio.spec()
    settings.format, settings.sorting = 5, None
    settings.samples = np.arange(SAMPLES) * INTERVAL / 1000
    settings.tracecount = SHOTS
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / f"{line}.sgy"
        with segyio.create(str(path), settings) as file:
            file.text[0] = segyio.tools.create_text_header({
                1: "CLIENT NORDHAVET ENERGY", 2: f"LINE {line}", 3: "AREA ISBRE, NORTH SEA",
                4: "CONTRACTOR POLAR SEISMIC", 5: "MIGRATED STACK, IEEE FLOATS",
                6: "COORDINATES UTM 31N ED50, SCALED BY 10",
            })
            file.bin.update({segyio.BinField.Interval: INTERVAL, segyio.BinField.Samples: SAMPLES, segyio.BinField.MeasurementSystem: 1})
            for at, (shot, x, y, _) in enumerate(shots(line)):
                times = np.arange(SAMPLES) * INTERVAL / 1e6
                signal = sum(
                    strength * (1 - 2 * (math.pi * 45 * (times - when)) ** 2) * np.exp(-((math.pi * 45 * (times - when)) ** 2))
                    for strength, when in ((1.0, 0.158 + 0.004 * math.sin(at / 9)), (-0.7, 0.236), (0.5, 0.301 + at * 0.0004))
                )
                trace = (signal + rng.normal(0, 0.03, SAMPLES)) * 1000
                file.trace[at] = np.zeros(SAMPLES, dtype=np.float32) if shot in dead else trace.astype(np.float32)
                file.header[at] = {
                    segyio.TraceField.TRACE_SEQUENCE_LINE: at + 1,
                    segyio.TraceField.TRACE_SEQUENCE_FILE: at + 1,
                    segyio.TraceField.FieldRecord: shot,
                    segyio.TraceField.TraceNumber: 1,
                    segyio.TraceField.EnergySourcePoint: shot,
                    segyio.TraceField.CDP: at + 1,
                    segyio.TraceField.TraceIdentificationCode: 2 if shot in dead else 1,
                    segyio.TraceField.SourceGroupScalar: -10,
                    segyio.TraceField.CoordinateUnits: 1,
                    segyio.TraceField.SourceX: round((x + moved) * 10),
                    segyio.TraceField.SourceY: round(y * 10),
                    segyio.TraceField.CDP_X: round((x + moved) * 10),
                    segyio.TraceField.CDP_Y: round(y * 10),
                    segyio.TraceField.TRACE_SAMPLE_COUNT: SAMPLES,
                    segyio.TraceField.TRACE_SAMPLE_INTERVAL: INTERVAL,
                }
        return path.read_bytes()


def seismic():
    put(FRIDAY, "subsurface/seismic/navigation/NH26_source.p190", navigation())
    put(FRIDAY, "subsurface/seismic/lines/NH26-101.sgy", seismic_line("NH26-101"))
    put(FRIDAY, "subsurface/seismic/lines/NH26-102.sgy", seismic_line("NH26-102", dead=(1030, 1031)))
    # Every position of this line is 75 metres too far east: three shots.
    put(MONDAY, "subsurface/seismic/lines/NH26-103.sgy", seismic_line("NH26-103", moved=3 * SHOT_SPACING))
    put(MONDAY, "subsurface/seismic/lines/NH26-201.sgy", seismic_line("NH26-201"))
    put(TUESDAY, "subsurface/seismic/lines/NH26-103.sgy", seismic_line("NH26-103"))


# --------------------------------------------------------------------------
# The licensing authority's map: a shapefile in a zip archive
# --------------------------------------------------------------------------


def licence_map(published, licences):
    """`licences`: (name, holder, valid to, rings), a ring as (east, north) from
    the platform in kilometres."""
    parts = {suffix: io.BytesIO() for suffix in ("shp", "shx", "dbf")}
    writer = shapefile.Writer(**parts, shapeType=shapefile.POLYGON, encoding="utf-8")
    writer.field("LICENCE", "C", 12)
    writer.field("HOLDER", "C", 40)
    writer.field("VALID_TO", "D")
    writer.field("AREA_KM2", "N", 10, 3)
    for name, holder, valid_to, rings in licences:
        points = [[(EAST + x * 1000, NORTH + y * 1000) for x, y in ring] for ring in rings]
        area = abs(sum(sum(x1 * y2 - x2 * y1 for (x1, y1), (x2, y2) in zip(ring, ring[1:])) / 2 for ring in rings))
        writer.poly(points)
        writer.record(name, holder, valid_to, round(area, 3))
    writer.close()
    content = {suffix: part.getvalue() for suffix, part in parts.items()}
    # A .dbf says when it was written: the day the authority published it.
    stamp = bytes([published.year - 1900, published.month, published.day])
    content["dbf"] = content["dbf"][:1] + stamp + content["dbf"][4:]
    content["cpg"] = b"UTF-8"
    content["prj"] = (
        b'PROJCS["ED50_UTM_zone_31N",GEOGCS["GCS_ED50",DATUM["D_European_1950",SPHEROID["International_1924",6378388,297]],'
        b'PRIMEM["Greenwich",0],UNIT["Degree",0.017453292519943295]],PROJECTION["Transverse_Mercator"],'
        b'PARAMETER["latitude_of_origin",0],PARAMETER["central_meridian",3],PARAMETER["scale_factor",0.9996],'
        b'PARAMETER["false_easting",500000],PARAMETER["false_northing",0],UNIT["Meter",1]]'
    )
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as archive:
        for suffix in ("shp", "shx", "dbf", "prj", "cpg"):
            entry = zipfile.ZipInfo(f"licences.{suffix}", (published.year, published.month, published.day, 8, 0, 0))
            entry.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(entry, content[suffix])
    return out.getvalue()


def licences():
    # Outer rings run clockwise. PL 1187 lies around a relinquished square.
    box = lambda west, south, east, north: [(west, south), (west, north), (east, north), (east, south), (west, south)]
    ours = ("PL 1201", "Nordhavet Energy", dt.date(2041, 2, 11), [[(-0.62, -4.0), (-0.62, 3.0), (1.5, 4.5), (4.0, 3.0), (4.0, -4.0), (-0.62, -4.0)]])
    west = ("PL 1187", "Skarv Petroleum", dt.date(2038, 2, 13), [box(-6.0, -4.0, -0.62, 3.0), box(-4.0, -1.0, -3.0, 0.0)[::-1]])
    south = ("PL 1190", "Østhavet Olje", dt.date(2027, 6, 30), [box(-6.0, -9.0, 4.0, -4.0)])
    old = ("PL 0977", "Lomvi Exploration", dt.date(2026, 3, 31), [box(4.0, -4.0, 9.0, 3.0)])
    put(FRIDAY, "subsurface/licences/offshore/licences_20260327.zip", licence_map(FRIDAY, [ours, west, south, old]))
    # PL 0977 has run out and is off the map, and PL 1190 is extended.
    south = (*south[:2], dt.date(2029, 6, 30), south[3])
    put(WEDNESDAY, "subsurface/licences/offshore/licences_20260401.zip", licence_map(WEDNESDAY, [ours, west, south]))


# --------------------------------------------------------------------------
# The ground under the anchors of a floating turbine: AGS4
# --------------------------------------------------------------------------


def ags(name, headings, units, types, rows):
    line = lambda *fields: ",".join('"' + str(field).replace('"', '""') + '"' for field in fields)
    return [line("GROUP", name), line("HEADING", *headings), line("UNIT", *units), line("TYPE", *types),
            *[line("DATA", *row) for row in rows], ""]


STRATA = [  # to this depth, legend, what it is, weight in kN/m3, cone resistance in MPa: at the top, and more a metre
    (2.0, "SAND", "Loose, grey, silty fine SAND with shell fragments", 18.0, 1.4, 0.9),
    (14.0, "CLAY", "Soft to firm, dark grey, slightly sandy CLAY", 17.2, 0.35, 0.052),
    (21.0, "SAND", 'Dense, grey, medium SAND with occasional 2" gravel lenses', 19.6, 16.0, 0.5),
    (30.0, "CLAY", "Very stiff, dark grey, fissured CLAY", 20.1, 2.6, 0.11),
]


def ground(issue, made, places, wrong_unit=()):
    """An investigation: the places, the layers that were found and a cone
    pushed down at each, read every half metre."""
    project = [("NHE-26-014", "Isbre floating turbine, anchor positions", "Nordhavet Energy", "Bunnfast Geoteknikk")]
    location, layers, cones = [], [], []
    for name, east, north, water, softer in places:
        location.append((name, "CP", f"{EAST + east:.2f}", f"{NORTH + north:.2f}", f"{-water:.2f}", f"{STRATA[-1][0]:.2f}"))
        above, rng = 0.0, random.Random(f"ground {name}")
        for base, legend, words, weight, first, more in STRATA:
            layers.append((name, f"{above:.2f}", f"{base:.2f}", words, legend, f"{weight:.1f}"))
            for step in range(round(above * 2) + (1 if above == 0 else 0), round(base * 2)):
                depth = step / 2
                resistance = (first + more * (depth - above)) * (softer if legend == "CLAY" else 1.0) * rng.uniform(0.96, 1.04)
                # The cone met a stone: a reading in clay that is not of clay.
                if name == "A2" and depth == 9.0:
                    resistance = 11.4
                shown = f"{resistance * 1000:.0f}" if name in wrong_unit else f"{resistance:.3f}"
                cones.append((name, "1", f"{depth:.2f}", shown, f"{resistance * (9 if legend == 'SAND' else 28):.1f}"))
            above = base
    parts = [
        ags("PROJ", ["PROJ_ID", "PROJ_NAME", "PROJ_CLNT", "PROJ_CONT"], ["", "", "", ""], ["ID", "X", "X", "X"], project),
        ags("TRAN", ["TRAN_ISNO", "TRAN_DATE", "TRAN_PROD", "TRAN_STAT", "TRAN_AGS", "TRAN_DLIM", "TRAN_RCON"],
            ["", "yyyy-mm-dd", "", "", "", "", ""], ["X", "DT", "X", "X", "X", "X", "X"],
            [(issue, made.isoformat(), "Bunnfast Geoteknikk", "Factual", "4.1", "|", "+")]),
        ags("LOCA", ["LOCA_ID", "LOCA_TYPE", "LOCA_NATE", "LOCA_NATN", "LOCA_GL", "LOCA_FDEP"], ["", "", "m", "m", "m", "m"],
            ["ID", "PA", "2DP", "2DP", "2DP", "2DP"], location),
        ags("GEOL", ["LOCA_ID", "GEOL_TOP", "GEOL_BASE", "GEOL_DESC", "GEOL_LEG", "GEOL_BWGT"], ["", "m", "m", "", "", "kN/m3"],
            ["ID", "2DP", "2DP", "X", "PA", "1DP"], layers),
        ags("SCPT", ["LOCA_ID", "SCPG_TESN", "SCPT_DPTH", "SCPT_RES", "SCPT_FRES"], ["", "", "m", "MPa", "kPa"],
            ["ID", "X", "2DP", "3DP", "1DP"], cones),
        # The file explains its own units, types and codes.
        ags("ABBR", ["ABBR_HDNG", "ABBR_CODE", "ABBR_DESC"], ["", "", ""], ["X", "X", "X"],
            [("LOCA_TYPE", "CP", "Cone penetration test"), ("GEOL_LEG", "CLAY", "Clay"), ("GEOL_LEG", "SAND", "Sand")]),
        ags("TYPE", ["TYPE_TYPE", "TYPE_DESC"], ["", ""], ["X", "X"],
            [("ID", "Unique identifier"), ("X", "Text"), ("PA", "Text listed in the ABBR group"), ("DT", "Date"),
             ("1DP", "Value; one decimal place"), ("2DP", "Value; two decimal places"), ("3DP", "Value; three decimal places")]),
        ags("UNIT", ["UNIT_UNIT", "UNIT_DESC"], ["", ""], ["X", "X"],
            [("m", "metre"), ("kN/m3", "kilonewtons per cubic metre"), ("MPa", "megapascals"),
             ("kPa", "kilopascals"), ("yyyy-mm-dd", "year month day")]),
    ]
    return "\r\n".join(line for part in parts for line in part)


def investigations():
    first = [("A1", 640.0, 910.0, 118.40, 1.0), ("A2", 700.0, 905.0, 118.65, 0.88)]
    put(FRIDAY, "subsurface/ground/anchors/issue_1.ags", ground("1", FRIDAY, first))
    # The second issue has a place more, whose cone resistance is in kPa under a
    # heading that says MPa. The third is corrected.
    second = [*first, ("A3", 668.0, 850.0, 118.90, 1.07)]
    put(MONDAY, "subsurface/ground/anchors/issue_2.ags", ground("2", MONDAY, second, wrong_unit=("A3",)))
    put(WEDNESDAY, "subsurface/ground/anchors/issue_3.ags", ground("3", WEDNESDAY, second))


# --------------------------------------------------------------------------


def write():
    maps()
    simulation()
    seismic()
    licences()
    investigations()


if __name__ == "__main__":
    write()
