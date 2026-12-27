"""What the tables of wells must hold, worked out from the log files, the well
register and the rules of rules/nordhavet.yaml."""

import csv
import re
from decimal import Decimal

from reading import DAYS, ESTATE, money


def register():
    with open(ESTATE / "rules" / "masters" / "wells.csv", encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def dim_well(_day):
    return [
        {
            "uwi": row["UWI"],
            "well_name": row["WELL_NAME"],
            "field": row["FIELD"],
            "licence": row["LICENCE"],
            "kb_m": Decimal(row["KB_M"]),
            "td_m": Decimal(row["TD_M"]),
            "status": row["STATUS"],
        }
        for row in register()
    ]


def read(text):
    """A LAS file as (header values, curve names, rows)."""
    header, curves, rows, section = {}, [], [], ""
    for line in text.splitlines():
        if line.startswith("~"):
            section = line[1]
        elif section == "A":
            rows.append([None if float(value) == -999.25 else Decimal(value) for value in line.split()])
        else:
            name, rest = re.match(r"\s*(\w+)\s*\.(.*)", line).groups()
            if section == "C":
                curves.append(name.lower())
            # The unit stands right after the dot, the value after a space.
            header[name] = rest.split(":")[0].partition(" ")[2].strip()
    return header, curves, rows


def judged(day):
    """The newest version of each file a day: (path, text, [(rule, severity)])."""
    files = {}
    for each in DAYS:
        below = ESTATE / "deliveries" / each / "wells/logs"
        if each <= day and below.is_dir():
            for path in sorted(below.rglob("*.las")):
                files.setdefault(path.relative_to(below).as_posix(), []).append(path.read_text("utf-8"))
    active = {row["UWI"]: row for row in register() if row["STATUS"] != "PLUGGED"}
    for path, versions in files.items():
        verdicts = []
        for text in versions:
            header, curves, rows = read(text)
            broken = []
            well = active.get(header["UWI"])
            if well is None:
                broken.append(("nordhavet.well.known", "error"))
            elif abs(Decimal(header["EKB"]) - Decimal(well["KB_M"])) > Decimal("0.5"):
                broken.append(("nordhavet.well.elevation", "error"))
            if max(row[curves.index("gr")] for row in rows) > 250:
                broken.append(("nordhavet.gamma.believable", "warning"))
            verdicts.append((text, broken))
        yield path, verdicts


def broken_rules(day):
    return [
        {"file_name": path.rsplit("/", 1)[1], "rule_id": rule, "severity": severity}
        for path, verdicts in judged(day)
        for rule, severity in verdicts[-1][1]
    ]


def on_trial(day):
    """The rule still in development: a density that stands still for more than
    20 depths."""
    found = []
    for path, verdicts in judged(day):
        _, curves, rows = read(verdicts[-1][0])
        at, longest, run, before = curves.index("rhob"), 0, 0, None
        for row in rows:
            run = run + 1 if row[at] is not None and row[at] == before else 1
            longest, before = max(longest, run), row[at]
        if longest > 20:
            found.append({"file_name": path.rsplit("/", 1)[1], "rule_id": "nordhavet.density.stuck", "severity": "warning"})
    return found


def loaded(day):
    """The log of each field, wellbore and run: its last good version, of its
    newest file."""
    logs = {}
    for each in [each for each in DAYS if each <= day]:
        for path, verdicts in judged(each):
            text, broken = verdicts[-1]
            if any(severity == "error" for _, severity in broken):
                continue
            place = tuple(path.split("/")[:3])
            came = max(d for d in DAYS if d <= each and (ESTATE / "deliveries" / d / "wells/logs" / path).is_file())
            if place not in logs or logs[place][0] <= came:
                logs[place] = came, path.rsplit("/", 1)[1], text, broken
    return logs


def logs(day):
    rows = []
    for (field, wellbore, run), (_, name, text, _) in loaded(day).items():
        _, curves, readings = read(text)
        for reading in readings:
            values = dict(zip(curves, reading))
            rows.append(
                {
                    "field": field,
                    "wellbore": wellbore,
                    "run": run,
                    "file_name": name,
                    **{curve: float(values[curve]) if values.get(curve) is not None else None for curve in ("dept", "gr", "rhob", "nphi")},
                }
            )
    return rows


def log_inventory(day):
    rows = []
    for (field, wellbore, run), (_, name, text, broken) in loaded(day).items():
        _, curves, readings = read(text)
        column = {curve: [row[at] for row in readings if row[at] is not None] for at, curve in enumerate(curves)}
        rows.append(
            {
                "field": field,
                "wellbore": wellbore,
                "run": run,
                "file_name": name,
                "top_m": money(min(column["dept"])),
                "base_m": money(max(column["dept"])),
                "depths": len(readings),
                "porosity_readings": len(column.get("nphi", [])),
                "gamma_mean": money(sum(column["gr"]) / len(column["gr"])),
                "density_mean": money(sum(column["rhob"]) / len(column["rhob"]), "0.001"),
                "warnings": sum(1 for _, severity in broken if severity == "warning"),
            }
        )
    return rows


TYPES = {
    "kb_m": "DECIMAL(6,2)",
    "td_m": "DECIMAL(8,2)",
    "dept": "DOUBLE",
    "gr": "DOUBLE",
    "rhob": "DOUBLE",
    "nphi": "DOUBLE",
    "top_m": "DECIMAL(9,2)",
    "base_m": "DECIMAL(9,2)",
    "gamma_mean": "DECIMAL(9,2)",
    "density_mean": "DECIMAL(9,3)",
}

TABLES = [
    ("nordhavet.gold.dim_well", dim_well, "", {}),
    ("nordhavet.qc.logs_findings", broken_rules, "outcome = 'fail'", {"file_name": r"split_part(replace(file_path, '\', '/'), '/', -1)"}),
    ("nordhavet.qc.rules_on_trial_findings", on_trial, "outcome = 'fail'", {"file_name": r"split_part(replace(file_path, '\', '/'), '/', -1)"}),
    ("nordhavet.bronze.logs", logs, "", {"file_name": "df_file_name"}),
    ("nordhavet.gold.log_inventory", log_inventory, "", {}),
]
