"""The people of Nordhavet and what their trips offshore take: the crew
register, courses, health certificates, laboratory results, the trip plan and
the cabins. Everybody here is made up."""

import datetime as dt
import json

from common import FRIDAY, MONDAY, TUESDAY, WEDNESDAY, put

# number: name, born, position, company, base, phone
CREW = {
    "NH-0104": ["Ingrid Solheim", "1979-04-02", "Offshore installation manager", "Nordhavet", "Bergen"],
    "NH-0117": ["Per Ødegård", "1971-11-23", "Maintenance supervisor", "Nordhavet", "Bergen"],
    "NH-0121": ["Amina Yusuf", "1988-07-15", "Process technician", "Nordhavet", "Bergen"],
    "NH-0133": ["Jonas Kvamme", "1984-06-12", "Process technician", "Nordhavet", "Stavanger"],
    "NH-0140": ["Silje Brekke", "1992-01-30", "Nurse", "Nordhavet", "Bergen"],
    "NH-0152": ["Tomasz Zieliński", "1980-09-08", "Mechanic", "Vestpumpe", "Stavanger"],
    "NH-0158": ["Marte Haugland", "1995-03-19", "Electrician", "Bergtun", "Bergen"],
    "NH-0163": ["Olav Tveit", "1966-12-05", "Crane operator", "Havbris", "Stavanger"],
    "NH-0170": ["Farah Rahimi", "1990-10-27", "Laboratory technician", "Nordhavet", "Bergen"],
    "NH-0176": ["Eirik Moen", "1987-02-14", "Wireline engineer", "Polar Wireline", "Stavanger"],
    "NH-0181": ["Liv Aas", "1975-08-21", "Cook", "Nordhavet", "Bergen"],
    "NH-0188": ["David Okafor", "1993-05-06", "Mechanic", "Vestpumpe", "Bergen"],
}


def crew():
    phones = {number: f"+47 900 {at:02} {at * 7 % 100:02}{at % 10}" for at, number in enumerate(CREW, 11)}
    people = {number: list(row) for number, row in CREW.items()}

    def register(day):
        lines = ["person_no;name;national_id;born;position;company;base;phone;next_of_kin;exported_at"]
        for at, (number, (name, born, position, company, base)) in enumerate(sorted(people.items())):
            # Begins with 99, which no national number does.
            national = f"99{int(number[3:]):04}{at:05}"
            lines.append(
                f"{number};{name};{national};{born};{position};{company};{base};{phones[number]};"
                f"Next of kin of {name.split()[0]};{day}T17:30:00Z"
            )
        put(day, "people/crew/crew.csv", "\n".join(lines) + "\n")

    register(FRIDAY)
    people["NH-0121"][2] = "Shift leader, process"
    phones["NH-0163"] = "+47 911 22 333"
    register(MONDAY)
    del people["NH-0181"]
    people["NH-0194"] = ["Ida Nygård", "1998-09-11", "Cook", "Nordhavet", "Bergen"]
    phones["NH-0194"] = "+47 900 55 194"
    register(TUESDAY)
    people["NH-0133"][4] = "Bergen"
    register(WEDNESDAY)


def courses():
    def listed(rows):
        return "person_no,course,completed_on,valid_years\n" + "".join(f"{','.join(map(str, row))}\n" for row in rows)

    done = {number: "14.09.2023" for number in CREW}
    done["NH-0133"] = "20.04.2022"  # runs out during his next trip
    done["NH-0188"] = "03.02.2025"
    put(FRIDAY, f"people/courses/courses_{FRIDAY:%Y%m%d}.csv", listed([n, "Basic safety", d, 4] for n, d in sorted(done.items())))
    put(TUESDAY, f"people/courses/courses_{TUESDAY:%Y%m%d}.csv", listed([["NH-0194", "Basic safety", "27.03.2026", 4]]))
    put(WEDNESDAY, f"people/courses/courses_{WEDNESDAY:%Y%m%d}.csv", listed([["NH-0133", "Basic safety", "31.03.2026", 4]]))


def certificates():
    """A FHIR Bundle a day from the company's doctor."""

    def patient(number, name, born):
        given, family = name.rsplit(" ", 1)
        return {
            "resourceType": "Patient",
            "id": f"p-{number[3:]}",
            "identifier": [{"system": "https://nordhavet.example/person", "value": number}],
            "name": [{"family": family, "given": [given]}],
            "birthDate": born,
        }

    def certificate(number, start, end, said, version, changed):
        return {
            "resourceType": "Observation",
            "id": f"hc-{number[3:]}",
            "meta": {"versionId": str(version), "lastUpdated": changed},
            "status": "final",
            "code": {"coding": [{"system": "https://nordhavet.example/codes", "code": "offshore-health-certificate"}]},
            "subject": {"reference": f"Patient/p-{number[3:]}"},
            "effectivePeriod": {"start": start, "end": end},
            "valueCodeableConcept": {"coding": [{"system": "https://nordhavet.example/codes", "code": said}]},
        }

    def bundle(day, resources):
        content = {
            "resourceType": "Bundle",
            "id": f"doctor-{day:%Y%m%d}",
            "type": "collection",
            "entry": [{"resource": resource} for resource in resources],
        }
        put(day, f"people/doctor/certificates_{day:%Y%m%d}.json", json.dumps(content, ensure_ascii=False, indent=1) + "\n")

    resources = []
    for number, (name, born, *_) in CREW.items():
        resources.append(patient(number, name, born))
        end = {"NH-0163": "2026-04-16", "NH-0152": "2026-03-20"}.get(number, "2027-02-10")
        start = f"{int(end[:4]) - 2}{end[4:]}"
        resources.append(certificate(number, start, end, "fit", 1, f"{start}T09:00:00Z"))
    bundle(FRIDAY, resources)
    # The mechanic whose certificate had run out has been to the doctor.
    bundle(MONDAY, [certificate("NH-0152", "2026-03-30", "2028-03-30", "fit", 2, "2026-03-30T08:20:00Z")])
    # One is off sick for a while, and one is new.
    bundle(
        TUESDAY,
        [
            certificate("NH-0170", "2026-03-31", "2028-03-31", "unfit", 2, "2026-03-31T10:05:00Z"),
            patient("NH-0194", "Ida Nygård", "1998-09-11"),
            certificate("NH-0194", "2026-03-31", "2028-03-31", "fit", 1, "2026-03-31T11:40:00Z"),
        ],
    )


def laboratory():
    """HL7 v2 messages (ORU^R01) from the laboratory, several to a file."""
    tests = {
        "718-7": ["Hemoglobin", "g/dL", "11.7-17.0"],
        "14749-6": ["Glucose", "mmol/L", "4.0-6.0"],
        "14682-9": ["Creatinine", "umol/L", "45-105"],
    }

    def message(number, control, reported, order, results):
        name, born = CREW[number][:2]
        given, family = name.rsplit(" ", 1)
        lines = [
            f"MSH|^~\\&|FJORDLAB|BERGEN|NORDHAVET|HSE|{reported}||ORU^R01^ORU_R01|{control}|P|2.5",
            f"PID|1||{number}^^^NORDHAVET||{family}^{given}||{born.replace('-', '')}",
            f"OBR|1||{order}|OFFSH^Offshore health check|||{reported}",
        ]
        for at, (code, value, flag, status) in enumerate(results, 1):
            words, unit, limits = tests[code]
            lines.append(f"OBX|{at}|NM|{code}^{words}^LN||{value}|{unit}|{limits}|{flag}|||{status}")
        return "\r".join(lines) + "\r"

    friday = [
        message("NH-0117", "FL2603270001", "20260327091500+0100", "LAB-55012", [("718-7", "14.9", "N", "F"), ("14749-6", "5.2", "N", "F"), ("14682-9", "82", "N", "F")]),
        message("NH-0158", "FL2603270002", "20260327093000+0100", "LAB-55013", [("718-7", "13.1", "N", "F"), ("14749-6", "7.9", "H", "F")]),
        message("NH-0176", "FL2603270003", "20260327101000+0100", "LAB-55014", [("718-7", "15.3", "N", "F")]),
    ]
    put(FRIDAY, f"people/laboratory/results_{FRIDAY:%Y%m%d}.hl7", "".join(friday).encode("latin-1"))
    monday = [message("NH-0188", "FL2603300001", "20260330084500+0200", "LAB-55031", [("718-7", "15.8", "N", "F"), ("14682-9", "131", "H", "F")])]
    put(MONDAY, f"people/laboratory/results_{MONDAY:%Y%m%d}.hl7", "".join(monday).encode("latin-1"))
    # The glucose of Friday was from a sample that had stood too long. The
    # laboratory sends it again, corrected.
    tuesday = [message("NH-0158", "FL2603310001", "20260331130000+0200", "LAB-55013", [("14749-6", "5.4", "N", "C")])]
    put(TUESDAY, f"people/laboratory/results_{TUESDAY:%Y%m%d}.hl7", "".join(tuesday).encode("latin-1"))


def trips():
    plan = {
        "T-2614": ["2026-04-01", "2026-04-15", "Bergen", ["NH-0104", "NH-0117", "NH-0121", "NH-0140", "NH-0170", "NH-0181"]],
        "T-2615": ["2026-04-08", "2026-04-22", "Stavanger", ["NH-0133", "NH-0152", "NH-0158", "NH-0163", "NH-0176", "NH-0188"]],
    }

    def write(day):
        lines = ["trip_no,departs_on,returns_on,heliport,person_no"]
        for trip, (departs, returns, heliport, people) in plan.items():
            lines += [f"{trip},{departs},{returns},{heliport},{person}" for person in sorted(people)]
        put(day, f"people/trips/plan_{day:%Y%m%d}.csv", "\n".join(lines) + "\n")

    write(FRIDAY)
    # The cabins come from the platform. Friday's list is of those who are out
    # there now, on a trip that is in no plan any more.
    out_there = ["trip_no,person_no,cabin,lifeboat"]
    out_there += [f"T-2612,{person},{101 + at // 2}{'AB'[at % 2]},{1 + at % 2}" for at, person in enumerate(["NH-0133", "NH-0152", "NH-0176"])]
    put(FRIDAY, f"people/cabins/cabins_{FRIDAY:%Y%m%d}.csv", "\n".join(out_there) + "\n")
    # Two visitors from the authorities have one too, and no trip of ours.
    cabins = ["trip_no,person_no,cabin,lifeboat"]
    for trip, (_, _, _, people) in plan.items():
        cabins += [f"{trip},{person},{101 + at // 2}{'AB'[at % 2]},{1 + at % 2}" for at, person in enumerate(people)]
    cabins += ["T-2614,V-0001,110A,2", "T-2614,V-0002,110B,2"]
    put(MONDAY, f"people/cabins/cabins_{MONDAY:%Y%m%d}.csv", "\n".join(cabins) + "\n")
    # The new cook takes the trip of the one who left, and one person is moved.
    plan["T-2614"][3].remove("NH-0181")
    plan["T-2614"][3].append("NH-0194")
    write(TUESDAY)
    put(TUESDAY, f"people/cabins/cabins_{TUESDAY:%Y%m%d}.csv", "trip_no,person_no,cabin,lifeboat\nT-2614,NH-0194,103B,2\n")
    # The lab technician is off sick and off the plan.
    plan["T-2614"][3].remove("NH-0170")
    write(WEDNESDAY)


def write():
    crew()
    courses()
    certificates()
    laboratory()
    trips()
