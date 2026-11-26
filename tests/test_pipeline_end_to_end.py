"""Pipeline completa su dati sintetici: laboratorio -> bronze -> dbt (silver/gold + test) -> export."""

import os
import subprocess
import sys
from pathlib import Path

import duckdb

from vo2max.config import DBT_PROJECT_DIR, PROJECT_ROOT
from vo2max.export_dashboard import export
from vo2max.lab_simulator import release_batch
from vo2max.load_bronze import load_new_tests


def dbt_build(warehouse: Path) -> subprocess.CompletedProcess:
    dbt = str(Path(sys.executable).with_name("dbt"))
    env = {**os.environ, "VO2_WAREHOUSE": str(warehouse), "PYTHONIOENCODING": "utf-8"}
    return subprocess.run(
        [dbt, "build", "--project-dir", str(DBT_PROJECT_DIR), "--profiles-dir", str(DBT_PROJECT_DIR)],
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


def test_end_to_end(raw_dir, tmp_path):
    landing, wh, q = tmp_path / "landing", tmp_path / "wh.duckdb", tmp_path / "quarantine"

    # Giorno 1 e giorno 2: dbt incrementale deve dare lo stesso risultato di un caricamento unico.
    release_batch(3, raw_dir, landing)
    load_new_tests(landing, wh, q)
    assert dbt_build(wh).returncode == 0
    release_batch(10, raw_dir, landing)
    load_new_tests(landing, wh, q)
    proc = dbt_build(wh)
    assert proc.returncode == 0, proc.stdout[-3000:]

    con = duckdb.connect(str(wh), read_only=True)
    one = lambda sql: con.execute(sql).fetchone()  # noqa: E731

    assert (
        one("SELECT count(*) FROM silver.silver_measure")[0]
        == one("SELECT count(*) FROM bronze.malaga_measure")[0]
    )
    assert con.execute("SELECT test_id, reason FROM silver.silver_quarantine_tests").fetchall() == [
        ("5_1", "no_vo2")
    ]
    # l'artefatto di FC (40 bpm in mezzo allo sforzo) è stato rimosso
    assert one("SELECT hr_bpm FROM silver.silver_measure WHERE test_id = '2_1' AND t_s = 400")[0] is None
    # il recupero è escluso: la fine dello sforzo è prima dell'ultimo campione
    assert one("SELECT min(recovery_s) FROM silver.silver_test_summary")[0] > 100

    # VO2 max misurato ~ valore "vero" del generatore (plateau)
    for test_id, truth in [("1_1", 55), ("3_1", 62), ("4_1", 40)]:
        lab = one(f"SELECT vo2max_lab FROM gold.gold_vo2max_measured WHERE test_id = '{test_id}'")[0]
        assert abs(lab - truth) < 0.5, (test_id, lab)
    assert one("SELECT count(*) FROM gold.gold_vo2max_comparison")[0] >= 1
    con.close()

    data = export(wh, tmp_path / "dashboard.json", tmp_path / "no_catalog.duckdb")
    assert data["totals"]["tests"] == 5 and data["totals"]["quarantined"] == 1
    assert "test_id" not in str(data["scatter"])
