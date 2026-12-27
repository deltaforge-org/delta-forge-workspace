"""What the tables of people must hold, worked out from the files."""

import csv
import datetime as dt
import io
import json

from reading import DAYS, ESTATE, versions


def lines(content, delimiter=","):
    return list(csv.DictReader(io.StringIO(content.decode("utf-8")), delimiter=delimiter))


def date(text):
    return dt.date.fromisoformat(text)


def years_later(day, years):
    try:
        return day.replace(year=day.year + years)
    except ValueError:
        return day.replace(year=day.year + years, day=28)


def crew(day):
    """Every version of every person, as a type 2 dimension keeps them."""
    kept, current = [], {}
    for each in DAYS:
        if each > day:
            break
        content = (ESTATE / "deliveries" / each / "people/crew/crew.csv").read_bytes()
        register = {
            line["person_no"]: {
                "person_no": line["person_no"],
                "name": line["name"],
                "position": line["position"],
                "company": line["company"],
                "base": line["base"],
                "birth_year": date(line["born"]).year,
            }
            for line in lines(content, ";")
        }
        for number, person in register.items():
            known = current.get(number)
            if known and all(known[key] == value for key, value in person.items()):
                continue
            if known:
                known["is_current"] = 0
            current[number] = {**person, "is_current": 1}
            kept.append(current[number])
        for number in [number for number in current if number not in register]:
            current.pop(number)["is_current"] = 0
    return kept


def courses(day):
    kept = {}
    for _, contents in sorted(versions(day, "people/courses", r"\.csv$").items()):
        for line in lines(contents[-1]):
            of, month, year = map(int, line["completed_on"].split("."))
            completed = dt.date(year, month, of)
            kept[line["person_no"], line["course"]] = {
                "person_no": line["person_no"],
                "course": line["course"],
                "completed_on": completed,
                "valid_years": int(line["valid_years"]),
                "valid_to": years_later(completed, int(line["valid_years"])),
            }
    return list(kept.values())


def resources(day, kind):
    kept = {}
    for _, contents in sorted(versions(day, "people/doctor", r"\.json$").items()):
        for entry in json.loads(contents[-1])["entry"]:
            if entry["resource"]["resourceType"] == kind:
                kept[entry["resource"]["id"]] = entry["resource"]
    return list(kept.values())


def patient_numbers(day):
    return [{"id": one["id"], "person_no": one["identifier"][0]["value"]} for one in resources(day, "Patient")]


def health_certificates(day):
    return [
        {
            "id": one["id"],
            "status": one["status"],
            "patient_id": one["subject"]["reference"].split("/")[1],
            "valid_from": date(one["effectivePeriod"]["start"]),
            "valid_to": date(one["effectivePeriod"]["end"]),
            "verdict": one["valueCodeableConcept"]["coding"][0]["code"],
        }
        for one in resources(day, "Observation")
    ]


def lab_results(day):
    kept = {}
    for _, contents in sorted(versions(day, "people/laboratory", r"\.hl7$").items()):
        for segment in contents[-1].decode("latin-1").split("\r"):
            part = segment.split("|")
            if part[0] == "MSH":
                # MSH-1 is the sign between the fields, so MSH-7 is the seventh.
                text = part[6]
                reported = dt.datetime.strptime(text, "%Y%m%d%H%M%S%z").astimezone(dt.timezone.utc)
            elif part[0] == "PID":
                person = part[3].split("^")[0]
            elif part[0] == "OBR":
                order = part[3]
            elif part[0] == "OBX":
                code = part[3].split("^")[0]
                kept[order, code] = {
                    "order_no": order,
                    "test_code": code,
                    "person_no": person,
                    "outside_limits": part[8] != "N",
                    "corrected": part[11] == "C",
                    "reported_at": f"{reported:%Y-%m-%dT%H:%M:%SZ}",
                }
    return list(kept.values())


def trips(day):
    """Day by day: the plan of the day first, then the cabins of the day."""
    kept = {}
    for each in DAYS:
        if each > day:
            break
        for path in (ESTATE / "deliveries" / each / "people/trips").glob("*.csv"):
            plan = {(line["trip_no"], line["person_no"]): line for line in lines(path.read_bytes())}
            kept = {key: {"cabin": None, "lifeboat": None} | kept.get(key, {}) | line for key, line in plan.items()}
        for path in (ESTATE / "deliveries" / each / "people/cabins").glob("*.csv"):
            for line in lines(path.read_bytes()):
                key = line["trip_no"], line["person_no"]
                if key in kept:
                    kept[key].update(cabin=line["cabin"], lifeboat=int(line["lifeboat"]))
    return [
        {
            "trip_no": row["trip_no"],
            "departs_on": date(row["departs_on"]),
            "returns_on": date(row["returns_on"]),
            "heliport": row["heliport"],
            "person_no": row["person_no"],
            "cabin": row["cabin"],
            "lifeboat": row["lifeboat"],
        }
        for row in kept.values()
    ]


def trip_check(day):
    people = {row["person_no"]: row for row in crew(day) if row["is_current"]}
    patients = {row["id"]: row["person_no"] for row in patient_numbers(day)}
    certificates = {patients[row["patient_id"]]: row for row in health_certificates(day)}
    course = {row["person_no"]: row["valid_to"] for row in courses(day) if row["course"] == "Basic safety"}
    results = lab_results(day)
    rows = []
    for trip in trips(day):
        number = trip["person_no"]
        certificate = certificates.get(number)
        if number not in people:
            verdict = "not in the crew register"
        elif certificate is None:
            verdict = "no health certificate"
        elif certificate["verdict"] != "fit":
            verdict = "not fit"
        elif certificate["valid_to"] < trip["departs_on"]:
            verdict = "health certificate has run out"
        elif certificate["valid_to"] < trip["returns_on"]:
            verdict = "health certificate runs out offshore"
        elif any(
            result["person_no"] == number and result["outside_limits"] and date(result["reported_at"][:10]) > certificate["valid_from"]
            for result in results
        ):
            verdict = "must see the doctor"
        elif number not in course or course[number] < trip["returns_on"]:
            verdict = "safety course runs out offshore"
        else:
            verdict = "cleared"
        rows.append(
            {
                "trip_no": trip["trip_no"],
                "person_no": number,
                "departs_on": trip["departs_on"],
                "returns_on": trip["returns_on"],
                "position": people.get(number, {}).get("position"),
                "verdict": verdict,
            }
        )
    return rows


TYPES = {"reported_at": "TIMESTAMP", "outside_limits": "BOOLEAN", "corrected": "BOOLEAN"}

TABLES = [
    ("nordhavet.gold.dim_crew", crew, "", {}),
    ("nordhavet.silver.courses", courses, "", {}),
    ("nordhavet.silver.patient_numbers", patient_numbers, "", {}),
    ("nordhavet.silver.health_certificates", health_certificates, "", {}),
    ("nordhavet.silver.lab_results", lab_results, "", {}),
    ("nordhavet.silver.trips", trips, "", {}),
    ("nordhavet.gold.trip_check", trip_check, "", {}),
]
