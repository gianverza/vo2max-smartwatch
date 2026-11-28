"""Caricamento incrementale dei test consegnati nello strato bronze (DuckDB).

Per ogni cartella di arrivo completa (_SUCCESS presente) e non ancora caricata:
1. valida i file (colonne attese, tipi convertibili, ID coerente con la cartella);
2. se validi: li inserisce in bronze.malaga_measure / bronze.malaga_subject, senza modificarne
   i valori, aggiungendo i metadati di lineage (file d'origine, impronta, esecuzione, ora);
3. se non validi: sposta la cartella in quarantena con il motivo, senza fermare la pipeline.

Ogni test è caricato in UNA transazione: o entrano misure + atleta + registro, o niente.
Il registro bronze.ingest_log rende il caricamento idempotente: un test già registrato
(caricato o in quarantena) non viene più toccato, anche se lo script viene rieseguito.

Uso:  python -m vo2max.load_bronze
"""

from __future__ import annotations

import hashlib
import logging
import shutil
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from vo2max.config import LANDING_MALAGA_DIR, QUARANTINE_DIR, WAREHOUSE_PATH
from vo2max.lab_simulator import SUCCESS_MARKER

log = logging.getLogger("load_bronze")

# Schema atteso della fonte: nome colonna -> tipo DuckDB. Se la fonte cambia, il test va in
# quarantena invece di entrare silenziosamente con colonne sbagliate.
MEASURE_COLUMNS = {
    "time": "INTEGER",
    "Speed": "DOUBLE",
    "HR": "INTEGER",
    "VO2": "INTEGER",
    "VCO2": "INTEGER",
    "RR": "INTEGER",
    "VE": "DOUBLE",
    "ID_test": "VARCHAR",
    "ID": "INTEGER",
}
SUBJECT_COLUMNS = {
    "Age": "DOUBLE",
    "Weight": "DOUBLE",
    "Height": "DOUBLE",
    "Humidity": "DOUBLE",
    "Temperature": "DOUBLE",
    "Sex": "INTEGER",
    "ID": "INTEGER",
    "ID_test": "VARCHAR",
}

DDL = """
CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.malaga_measure (
    "time" INTEGER, Speed DOUBLE, HR INTEGER, VO2 INTEGER, VCO2 INTEGER, RR INTEGER, VE DOUBLE,
    ID_test VARCHAR, ID INTEGER,
    _row_number INTEGER,        -- posizione della riga nel file (ordine dei respiri)
    _source_file VARCHAR,
    _file_sha256 VARCHAR,
    _run_id VARCHAR,
    _ingested_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS bronze.malaga_subject (
    Age DOUBLE, Weight DOUBLE, Height DOUBLE, Humidity DOUBLE, Temperature DOUBLE,
    Sex INTEGER, ID INTEGER, ID_test VARCHAR,
    _source_file VARCHAR,
    _file_sha256 VARCHAR,
    _run_id VARCHAR,
    _ingested_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS bronze.ingest_log (
    test_id VARCHAR PRIMARY KEY,
    status VARCHAR NOT NULL,          -- 'loaded' | 'quarantined'
    reason VARCHAR,
    measure_rows INTEGER,
    measure_sha256 VARCHAR,
    subject_sha256 VARCHAR,
    run_id VARCHAR NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze.run_log (
    run_id VARCHAR PRIMARY KEY,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    found INTEGER,
    loaded INTEGER,
    quarantined INTEGER,
    skipped INTEGER
);

-- Seconda fonte (ACTES, cicloergometro): una riga per BATTITO cardiaco, valori invariati.
CREATE TABLE IF NOT EXISTS bronze.actes_measure (
    ID INTEGER, "time" DOUBLE, RR INTEGER, VO2 DOUBLE, power INTEGER,
    _row_number INTEGER,
    _source_file VARCHAR,
    _file_sha256 VARCHAR,
    _run_id VARCHAR,
    _ingested_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS bronze.actes_subject (
    ID INTEGER, age INTEGER, Weight DOUBLE, Height INTEGER, P_vt1 INTEGER, P_vt2 INTEGER, sport VARCHAR,
    _source_file VARCHAR,
    _file_sha256 VARCHAR,
    _run_id VARCHAR,
    _ingested_at TIMESTAMPTZ
);

-- Registro dei file caricati come fotografia completa (fonti piccole e statiche).
CREATE TABLE IF NOT EXISTS bronze.file_log (
    source VARCHAR,
    file_name VARCHAR,
    file_sha256 VARCHAR,
    rows_loaded INTEGER,
    run_id VARCHAR,
    loaded_at TIMESTAMPTZ
);
"""


class ValidationError(Exception):
    """Il test consegnato non rispetta lo schema atteso."""


@dataclass
class RunResult:
    run_id: str
    found: int = 0
    loaded: int = 0
    quarantined: int = 0
    skipped: int = 0


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _read_validated(con: duckdb.DuckDBPyConnection, path: Path, columns: dict[str, str], table: str):
    """Legge un CSV con tipi ESPLICITI in una tabella temporanea; errore se non è conforme."""
    if not path.exists():
        raise ValidationError(f"{path.name} mancante")
    header = path.read_text(encoding="utf-8").splitlines()[:1]
    found_cols = header[0].split(",") if header else []
    if found_cols != list(columns):
        raise ValidationError(f"{path.name}: colonne {found_cols}, attese {list(columns)}")
    try:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {table} AS "
            "SELECT *, row_number() OVER () AS _row_number "
            "FROM read_csv(?, header=true, columns=?, auto_detect=false)",
            [str(path), columns],
        )
    except duckdb.Error as exc:
        raise ValidationError(f"{path.name}: valori non convertibili ({exc.__class__.__name__})") from exc
    n = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    if n == 0:
        raise ValidationError(f"{path.name} vuoto")
    return n


def _validate_test(con, test_dir: Path) -> int:
    test_id = test_dir.name
    n_measure = _read_validated(con, test_dir / "measure.csv", MEASURE_COLUMNS, "tmp_measure")
    n_subject = _read_validated(con, test_dir / "subject.csv", SUBJECT_COLUMNS, "tmp_subject")
    if n_subject != 1:
        raise ValidationError(f"subject.csv: {n_subject} righe, attesa 1")
    ids = {
        r[0]
        for r in con.execute(
            "SELECT DISTINCT ID_test FROM tmp_measure UNION SELECT DISTINCT ID_test FROM tmp_subject"
        ).fetchall()
    }
    if ids != {test_id}:
        raise ValidationError(f"ID_test nei file {sorted(map(str, ids))} diverso dalla cartella {test_id}")
    return n_measure


def _quarantine(test_dir: Path, reason: str, quarantine_dir: Path) -> None:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    target = quarantine_dir / test_dir.name
    if target.exists():
        shutil.rmtree(target)
    shutil.move(str(test_dir), str(target))
    (target / "_REASON.txt").write_text(reason + "\n", encoding="utf-8")


def load_new_tests(
    landing_dir: Path = LANDING_MALAGA_DIR,
    warehouse_path: Path = WAREHOUSE_PATH,
    quarantine_dir: Path = QUARANTINE_DIR,
) -> RunResult:
    run = RunResult(run_id=uuid.uuid4().hex[:12])
    started = datetime.now(UTC)
    warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(warehouse_path))
    try:
        con.execute(DDL)
        done = {r[0] for r in con.execute("SELECT test_id FROM bronze.ingest_log").fetchall()}
        ready = (
            sorted(p.parent for p in landing_dir.glob(f"*/{SUCCESS_MARKER}")) if landing_dir.exists() else []
        )
        run.found = len(ready)

        for test_dir in ready:
            test_id = test_dir.name
            if test_id in done:
                run.skipped += 1
                continue
            now = datetime.now(UTC)
            try:
                n_rows = _validate_test(con, test_dir)
            except ValidationError as exc:
                log.warning("%s: in quarantena (%s)", test_id, exc)
                con.execute(
                    "INSERT INTO bronze.ingest_log VALUES (?, 'quarantined', ?, NULL, NULL, NULL, ?, ?)",
                    [test_id, str(exc), run.run_id, now],
                )
                _quarantine(test_dir, str(exc), quarantine_dir)
                run.quarantined += 1
                continue

            m_sha, s_sha = _sha256(test_dir / "measure.csv"), _sha256(test_dir / "subject.csv")
            meta = [run.run_id, now]
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute(
                    "INSERT INTO bronze.malaga_measure SELECT *, ?, ?, ?, ? FROM tmp_measure",
                    [(test_dir / "measure.csv").as_posix(), m_sha, *meta],
                )
                con.execute(
                    "INSERT INTO bronze.malaga_subject "
                    "SELECT * EXCLUDE (_row_number), ?, ?, ?, ? FROM tmp_subject",
                    [(test_dir / "subject.csv").as_posix(), s_sha, *meta],
                )
                con.execute(
                    "INSERT INTO bronze.ingest_log VALUES (?, 'loaded', NULL, ?, ?, ?, ?, ?)",
                    [test_id, n_rows, m_sha, s_sha, *meta],
                )
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            run.loaded += 1

        con.execute(
            "INSERT INTO bronze.run_log VALUES (?, ?, ?, ?, ?, ?, ?)",
            [run.run_id, started, datetime.now(UTC), run.found, run.loaded, run.quarantined, run.skipped],
        )
    finally:
        con.close()
    log.info(
        "Run %s: trovati %d, caricati %d, quarantena %d, già presenti %d",
        run.run_id,
        run.found,
        run.loaded,
        run.quarantined,
        run.skipped,
    )
    return run


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_new_tests()


if __name__ == "__main__":
    main()
