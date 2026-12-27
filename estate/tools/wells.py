"""The well logs a logging contractor delivers: LAS 2.0 files, one per run, and
the recording each of them was made from: DLIS, with all the tools wrote."""

import datetime as dt
import math
import random
import tempfile
from functools import partial
from pathlib import Path

import numpy as np
from dliswriter import DLISFile, enums

from common import FRIDAY, MONDAY, TUESDAY, WEDNESDAY, put

rng = random.Random(721)


def log(well, start, stop, kelly_bushing, day, gamma=None, density=0.0, stuck=(0, 0), porosity=False, steps=0.5):
    """A log from `start` to `stop` metres. `gamma` gives a reading of its own
    at some depths. Between the depths of `stuck` the density stands still."""
    curves = [("DEPT.M", "MEASURED DEPTH"), ("GR  .GAPI", "GAMMA RAY"), ("RHOB.G/C3", "BULK DENSITY")]
    if porosity:
        curves.append(("NPHI.V/V", "NEUTRON POROSITY"))
    lines = [
        "~VERSION INFORMATION",
        " VERS.                  2.0 : CWLS LOG ASCII STANDARD - VERSION 2.0",
        " WRAP.                   NO : ONE LINE PER DEPTH STEP",
        "~WELL INFORMATION",
        f" STRT.M          {start:<27.4f}: START DEPTH",
        f" STOP.M          {stop:<27.4f}: STOP DEPTH",
        f" STEP.M          {steps:<27.4f}: STEP",
        " NULL.           -999.2500                  : NULL VALUE",
        " COMP.           NORDHAVET ENERGY           : COMPANY",
        f" WELL.           {well:<27}: WELL",
        " FLD .           ISBRE                      : FIELD",
        " LOC .           NORTH SEA                  : LOCATION",
        " CTRY.           NO                         : COUNTRY",
        " SRVC.           POLAR WIRELINE             : SERVICE COMPANY",
        f" DATE.           {day:<27}: LOG DATE",
        f" UWI .           {'NO 7/12-' + well:<27}: UNIQUE WELL ID",
        "~PARAMETER INFORMATION",
        f" EKB .M          {kelly_bushing:<27.2f}: ELEVATION KELLY BUSHING",
        "~CURVE INFORMATION",
        *(f" {name:<16}{'':<27}: {words}" for name, words in curves),
        "~A",
    ]
    for at in range(round((stop - start) / steps) + 1):
        depth = start + at * steps
        shale = 0.5 + 0.5 * math.sin(depth / 7)
        reading = (gamma or {}).get(depth, 25 + 95 * shale + rng.uniform(-4, 4))
        bulk = 2.25 + 0.3 * shale + rng.uniform(-0.01, 0.01) + density
        if stuck[0] <= depth < stuck[1]:
            bulk = 2.4
        values = [f"{depth:10.4f}", f"{reading:9.3f}", f"{bulk:9.3f}"]
        if porosity:
            # The tool sat above the others, so it has no reading at the end.
            values.append(f"{0.28 - 0.15 * shale:9.3f}" if depth <= stop - 10 else f"{-999.25:9.2f}")
        lines.append(" ".join(values))
    return "\n".join(lines) + "\n"


def recording(well, run, text, day, tools, remarks, true_gamma=None, stuck=(0, 0)):
    """The DLIS file behind a log: its curves, the pull on the cable and a sonic
    waveform at each depth, and which tools ran. `true_gamma` is what the tool
    read where the LAS file says something else."""
    rows = [[float(value) for value in line.split()] for line in text.partition("~A\n")[2].splitlines()]
    depth = np.array([row[0] for row in rows])
    gamma = np.array([(true_gamma or {}).get(row[0], row[1]) for row in rows], dtype=np.float32)
    density = np.array([row[2] for row in rows], dtype=np.float32)
    # The cable carries tools and itself, and pulls hard where they are stuck.
    held = (depth >= stuck[0]) & (depth < stuck[1])
    tension = np.round(8.2 + 0.0021 * depth + np.where(held, 6.5, 0.15 * np.sin(depth)), 2).astype(np.float32)
    at, sample = np.arange(len(rows))[:, None], np.arange(24)[None, :]
    waveform = np.round(900 * np.exp(-sample / 9) * np.sin(sample * (0.7 + 0.02 * np.sin(at / 9)))).astype(np.int16)

    file = DLISFile(set_identifier=f"{well} {run}")
    part = file.add_logical_file(fh_id=f"{well} {run}", fh_identifier="1", fh_sequence_number=1)
    add = lambda what: partial(getattr(part, f"add_{what}"), set_name="MAIN")
    add("origin")(
        "DEFINING", file_set_number=1, file_set_name=well, file_number=1, file_type="FIELD", well_name=well,
        field_name="ISBRE", company="NORDHAVET ENERGY", run_number=int(run[3:]), producer_name="POLAR WIRELINE",
        order_number=f"PW-{day:%y%m%d}", creation_time=dt.datetime(day.year, day.month, day.day, 4, 30, tzinfo=dt.timezone.utc),
    )
    channel = lambda name, data, words, units=None: add("channel")(name, data=data, long_name=words, **({"units": units} if units else {}))
    channels = {
        "GR": [channel("GR", gamma, "Gamma ray", "gAPI")],
        "DENS": [channel("RHOB", density, "Bulk density", "g/cm3")],
        "SONIC": [channel("WF", waveform, "Sonic waveform")],
    }
    if len(rows[0]) > 3:
        porosity = np.array([row[3] for row in rows], dtype=np.float32)
        channels["NEUT"] = [channel("NPHI", porosity, "Neutron porosity")]
    index = channel("TDEP", depth, "Depth of the tool", "m")
    pull = channel("TENS", tension, "Cable tension", "kN")
    for name, (words, serial) in tools.items():
        body = add("equipment")(f"{name}-{serial}", trademark_name=name, eq_type="Tool", serial_number=serial, status=1)
        add("tool")(name, description=words, status=1, parts=[body], channels=channels[name])
    frame = [index, *(one for name in tools for one in channels[name]), pull]
    add("frame")("MAIN", channels=frame, index_type=enums.FrameIndexType.BOREHOLE_DEPTH)
    add("parameter")("BS", long_name="Bit size", values=[8.5])
    add("comment")("REMARKS", text=remarks)
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "log.dlis"
        file.write(str(path), output_chunk_size=2**20)
        return path.read_bytes()


def recordings(good, second, deeper):
    triple = {
        "GR": ("Gamma ray", "G-311"),
        "DENS": ("Density", "D-1042"),
        "NEUT": ("Neutron", "N-207"),
        "SONIC": ("Sonic", "S-88"),
    }
    first = recording("NH-21", "run1", good, dt.date(2026, 3, 24), triple, ["Good hole, no overpull."])
    put(FRIDAY, "wells/recordings/ISBRE/NH-21/run1/NH-21_r1.dlis", first)
    put(FRIDAY, "wells/recordings/ISBRE/NH-22/run1/NH-22_r1.dlis",
        recording("NH-22", "run1", second, dt.date(2026, 3, 25), triple, ["Good hole, no overpull."]))
    # What the LAS file does not say: the gamma ray read 41.2 where it has 412,
    # and the density stood still because the tools were stuck.
    without = {name: tool for name, tool in triple.items() if name != "NEUT"} | {"DENS": ("Density", "D-0967")}
    put(MONDAY, "wells/recordings/ISBRE/NH-21/run2/NH-21_r2.dlis",
        recording("NH-21", "run2", deeper, dt.date(2026, 3, 28), without,
                  ["Tools stuck from 1655 to 1640 m, pulled free.", "Density not to be used over that part."],
                  true_gamma={1622.5: 41.2}, stuck=(1640.0, 1655.0)))


def write():
    good = log("NH-21", 1500.0, 1580.0, 32.0, "2026-03-24", porosity=True)
    put(FRIDAY, "wells/logs/ISBRE/NH-21/run1/NH-21_r1.las", good)
    # Its kelly bushing is 3.5 m from the well register's.
    second = log("NH-22", 1610.0, 1700.0, 34.0, "2026-03-25", porosity=True)
    put(FRIDAY, "wells/logs/ISBRE/NH-22/run1/NH-22_r1.las", second)
    put(MONDAY, "wells/logs/ISBRE/NH-22/run1/NH-22_r1.las", second.replace(".M          34.00 ", ".M          30.50 "))
    # One reading that no formation gives: worth a warning, not a refusal. The
    # density stands still for 15 metres, which only a rule on trial sees.
    deeper = log("NH-21", 1580.0, 1660.0, 32.0, "2026-03-28", gamma={1622.5: 412.0}, stuck=(1640.0, 1655.0))
    put(MONDAY, "wells/logs/ISBRE/NH-21/run2/NH-21_r2.las", deeper)
    recordings(good, second, deeper)
    # A well that nobody has put in the register yet.
    put(TUESDAY, "wells/logs/ISBRE/NH-24/run1/NH-24_r1.las", log("NH-24", 1490.0, 1550.0, 31.0, "2026-03-30"))
    # The contractor's final version of the first log, under a new name: the
    # density tool was calibrated again.
    rng.seed(721)
    final = log("NH-21", 1500.0, 1580.0, 32.0, "2026-03-24", density=0.02, porosity=True)
    put(WEDNESDAY, "wells/logs/ISBRE/NH-21/run1/NH-21_r1_final.las", final)
