"""The surveys a directional drilling contractor sends: WITSML 1.4.1.1
trajectories, one file per well, sent again with every section drilled.

A survey is what the tool in the hole measured: how far it has gone (measured
depth), how much it leans (inclination) and which way (azimuth, from grid
north). Where the well is, is not in the file. We work that out."""

import datetime as dt

from common import FRIDAY, MONDAY, TUESDAY, WEDNESDAY, put

# Each well is a list of what it was steered to: at this measured depth, this
# inclination and azimuth. Between two the angles change evenly.
PLANS = {
    "NH-19": [(0, 0.4, 30), (1200, 1.1, 48), (2380, 1.6, 55)],
    "NH-21": [(0, 0, 0), (420, 0, 0), (840, 35, 62), (2450, 36, 64)],
    "NH-22": [(0, 0, 0), (400, 0, 0), (900, 42, 141), (2600, 41, 139)],
    "NH-24": [(0, 0, 0), (450, 0, 0), (930, 38, 243), (1900, 39, 246)],
}


def plan(well, depth):
    """Inclination and azimuth the well was steered to at a depth."""
    points = PLANS[well]
    for (from_md, from_inc, from_azi), (to_md, to_inc, to_azi) in zip(points, points[1:]):
        if from_md <= depth <= to_md:
            part = (depth - from_md) / (to_md - from_md)
            turn = to_azi if from_inc == 0 else from_azi + part * (to_azi - from_azi)
            return from_inc + part * (to_inc - from_inc), turn
    raise ValueError(f"{well} is not drilled to {depth}")


def stations(well, last, step=30.0):
    """The stations down to `last`, a stand of pipe apart, each a little off the
    plan as a steered well is."""
    rows, number = [], 0
    depth = 0.0
    while depth <= last:
        inclination, azimuth = plan(well, depth)
        if inclination:
            inclination += 0.35 * (((number * 7) % 5) - 2) / 2
            azimuth += 0.8 * (((number * 11) % 7) - 3) / 3
        rows.append([number, depth, round(inclination, 2), round(azimuth % 360, 2)])
        number, depth = number + 1, depth + step
    return rows


def trajectory(well, name, rows, made, final=False):
    kind = "gyro" if final else "MWD"
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<trajectorys xmlns="http://www.witsml.org/schemas/1series" version="1.4.1.1">',
        f'  <trajectory uidWell="w-{well}" uidWellbore="wb-{well}" uid="t-{well}-{kind.lower()}">',
        f"    <nameWell>{well}</nameWell>",
        f"    <nameWellbore>{well}</nameWellbore>",
        f"    <name>{name}</name>",
        f"    <dTimTrajStart>{made:%Y-%m-%d}T06:00:00Z</dTimTrajStart>",
        f'    <mdMn uom="m">{rows[0][1]:.2f}</mdMn>',
        f'    <mdMx uom="m">{rows[-1][1]:.2f}</mdMx>',
        "    <serviceCompany>Fjell Directional</serviceCompany>",
        "    <aziRef>grid north</aziRef>",
    ]
    for number, depth, inclination, azimuth in rows:
        lines += [
            f'    <trajectoryStation uid="{well}-{number:03d}">',
            f"      <typeTrajStation>{'gyro' if final else 'magnetic MWD'}</typeTrajStation>",
            f'      <md uom="m">{depth:.2f}</md>',
            f'      <incl uom="dega">{inclination:.2f}</incl>',
            f'      <azi uom="dega">{azimuth:.2f}</azi>',
            "    </trajectoryStation>",
        ]
    return "\n".join(lines + ["  </trajectory>", "</trajectorys>"]) + "\n"


def write():
    # NH-19 is an exploration well from before the platform, plugged long ago.
    # NH-24 is steered past it, 150 metres to the west of the platform.
    for well, last in (("NH-19", 2370.0), ("NH-21", 2430.0), ("NH-22", 2580.0)):
        rows = stations(well, last)
        put(FRIDAY, f"drilling/surveys/{well}/{well}_final.xml", trajectory(well, "Final survey", rows, dt.date(2025, 6, 12), True))
    # NH-24 is being drilled. Its file is sent whole every time, and is longer.
    for day, last in ((FRIDAY, 1080.0), (MONDAY, 1410.0), (TUESDAY, 1620.0)):
        rows = stations("NH-24", last)
        if day == MONDAY:
            # The casing of NH-19 pulled at the compass of one station.
            rows[33][3] = 291.40
        put(day, "drilling/surveys/NH-24/NH-24_mwd.xml", trajectory("NH-24", "While drilling", rows, FRIDAY))
    # The well is cased, and a gyro has been run, which no steel disturbs. Its
    # file has another name, and takes the place of the one before it.
    final = [[number, depth, round(inc + (0.12 if inc else 0), 2), round((azi + (0.45 if inc else 0)) % 360, 2)]
             for number, depth, inc, azi in stations("NH-24", 1890.0)]
    put(WEDNESDAY, "drilling/surveys/NH-24/NH-24_final.xml", trajectory("NH-24", "Final survey", final, WEDNESDAY, True))
