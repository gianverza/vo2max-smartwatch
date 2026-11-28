"""Dati SINTETICI con la stessa forma della fonte Malaga.

I test non usano mai i dati reali (licenza PhysioNet, e la CI deve girare ovunque):
generiamo pochi test finti ma realistici (riscaldamento, rampa, recupero), più casi
problematici voluti: un test senza VO2 e un artefatto di frequenza cardiaca.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

MEASURE_HEADER = ["time", "Speed", "HR", "VO2", "VCO2", "RR", "VE", "ID_test", "ID"]
SUBJECT_HEADER = ["Age", "Weight", "Height", "Humidity", "Temperature", "Sex", "ID", "ID_test"]


def synthetic_test(athlete_id: int, weight: float, age: float, fitness: float, with_vo2: bool = True):
    """Un test a rampa: 180 s a 5 km/h, poi +0,1 km/h ogni 6 s fino al picco, poi recupero.

    fitness = VO2 max "vero" in mL/kg/min: il VO2 segue ACSM e si appiattisce al plateau.
    """
    test_id = f"{athlete_id}_1"
    peak_speed = (fitness - 3.5) / 0.2 * 60 / 1000 + 1.0  # km/h a cui si raggiunge il plateau, +1
    hrmax = 208 - 0.7 * age
    rows, t, speed, phase = [], 0, 5.0, "warmup"
    while True:
        if phase == "warmup" and t >= 180:
            phase = "ramp"
        if phase == "ramp":
            speed = round(5.0 + 0.1 * ((t - 180) // 6), 1)
            if speed >= peak_speed:
                phase, t_end = "recovery", t
        if phase == "recovery":
            speed = 5.0
            if t - t_end > 120:
                break
        v_m_min = speed * 1000 / 60
        vo2_rel = min(0.2 * v_m_min + 3.5, fitness)
        hr = round(60 + (hrmax - 60) * min(vo2_rel / fitness, 1.0))
        if phase == "recovery":
            hr = round(hrmax - (t - t_end) * 0.3)
            vo2_rel = max(10.0, fitness - (t - t_end) * 0.2)
        if athlete_id == 2 and t == 400:
            hr = 40  # artefatto del sensore
        vo2 = round(vo2_rel * weight) if with_vo2 else ""
        vco2 = round(vo2_rel * weight * 0.95) if with_vo2 else ""
        rows.append([t, speed, hr, vo2, vco2, 30, 60.5, test_id, athlete_id])
        t += 2
    subject = [age, weight, 175.0, 45.0, 22.0, 0, athlete_id, test_id]
    return rows, subject


@pytest.fixture
def raw_dir(tmp_path: Path) -> Path:
    """Cartella 'raw' con 5 test sintetici, di cui uno (ID 5) senza VO2."""
    raw = tmp_path / "raw"
    raw.mkdir()
    specs = [(1, 70, 25, 55), (2, 80, 35, 45), (3, 60, 22, 62), (4, 75, 45, 40), (5, 72, 30, 50)]
    measures, subjects = [], []
    for athlete_id, weight, age, fitness in specs:
        rows, subject = synthetic_test(athlete_id, weight, age, fitness, with_vo2=athlete_id != 5)
        measures += rows
        subjects.append(subject)
    with (raw / "test_measure.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(MEASURE_HEADER)
        w.writerows(measures)
    with (raw / "subject-info.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(SUBJECT_HEADER)
        w.writerows(subjects)
    return raw


ACTES_MEASURE_HEADER = ["ID", "time", "RR", "VO2", "power"]
ACTES_SUBJECT_HEADER = ["ID", "age", "Weight", "Height", "P_vt1", "P_vt2", "sport"]


def synthetic_actes_test(athlete_id: int, weight: float, fitness: float):
    """Cicloergometro come ACTES: riposo a tempo negativo, 3 min a 50 W, +15 W/min, recupero.

    Una riga per battito (RR in ms), VO2 in L/min; fitness = VO2 max "vero" in mL/kg/min.
    """
    rows, t, hr_max = [], -60.0, 195.0
    peak_w = 50 + 15 * 12  # 12 minuti di rampa
    while t < 180 + 12 * 60 + 60:
        if t < 0:
            power = 0
        elif t < 180:
            power = 50
        elif t < 180 + 12 * 60:
            power = 50 + 15 * int((t - 180) // 60 + 1)
        else:
            power = 0  # recupero
        frac = min(power / peak_w, 1.0) if power else 0.15
        vo2_rel = 6 + (fitness - 6) * frac
        hr = 70 + (hr_max - 70) * frac
        rr = round(60000 / hr)
        rows.append([athlete_id, round(t, 3), rr, round(vo2_rel * weight / 1000, 6), power])
        t += rr / 1000
    return rows, [athlete_id, 15, weight, 170, 100, 150, "fencing" if athlete_id == 1 else "kayak"]


@pytest.fixture
def actes_dir(tmp_path: Path) -> Path:
    """Cartella 'raw' ACTES sintetica: 2 atleti (scherma 40, kayak 48 mL/kg/min)."""
    raw = tmp_path / "raw_actes"
    raw.mkdir()
    measures, subjects = [], []
    for athlete_id, weight, fitness in [(1, 60, 40), (2, 65, 48)]:
        rows, subject = synthetic_actes_test(athlete_id, weight, fitness)
        measures += rows
        subjects.append(subject)
    for name, header, data in [
        ("test_measure.csv", ACTES_MEASURE_HEADER, measures),
        ("subject-info.csv", ACTES_SUBJECT_HEADER, subjects),
    ]:
        with (raw / name).open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(data)
    return raw
