"""The well logs a logging contractor delivers: LAS 2.0 files, one per run."""

import math
import random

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
    # A well that nobody has put in the register yet.
    put(TUESDAY, "wells/logs/ISBRE/NH-24/run1/NH-24_r1.las", log("NH-24", 1490.0, 1550.0, 31.0, "2026-03-30"))
    # The contractor's final version of the first log, under a new name: the
    # density tool was calibrated again.
    rng.seed(721)
    final = log("NH-21", 1500.0, 1580.0, 32.0, "2026-03-24", density=0.02, porosity=True)
    put(WEDNESDAY, "wells/logs/ISBRE/NH-21/run1/NH-21_r1_final.las", final)
