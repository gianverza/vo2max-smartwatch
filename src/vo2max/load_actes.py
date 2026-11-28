"""Caricamento della seconda fonte (ACTES, cicloergometro) nello strato bronze.

ACTES è un archivio piccolo e chiuso (18 test, 2017-18): non ha senso simulare un flusso
giornaliero. Lo carichiamo come FOTOGRAFIA COMPLETA (full refresh), un pattern diverso da Malaga:

- se l'impronta dei file è già nel registro bronze.file_log, non si fa nulla (idempotente);
- se i file sono cambiati (es. nuova versione del dataset), le tabelle bronze di ACTES vengono
  sostituite per intero, in UNA transazione: chi legge vede o la vecchia fotografia o la nuova.

Lo schema dei file è validato con tipi espliciti come per Malaga: se la fonte cambia formato,
il caricamento si ferma con un errore chiaro invece di caricare colonne sbagliate.

Uso:  python -m vo2max.load_actes
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from vo2max.config import RAW_ACTES_DIR, WAREHOUSE_PATH
from vo2max.ingest_physionet import sha256_file
from vo2max.load_bronze import DDL, ValidationError

log = logging.getLogger("load_actes")

MEASURE_COLUMNS = {"ID": "INTEGER", "time": "DOUBLE", "RR": "INTEGER", "VO2": "DOUBLE", "power": "INTEGER"}
SUBJECT_COLUMNS = {
    "ID": "INTEGER",
    "age": "INTEGER",
    "Weight": "DOUBLE",
    "Height": "INTEGER",
    "P_vt1": "INTEGER",
    "P_vt2": "INTEGER",
    "sport": "VARCHAR",
}
FILES = {
    "test_measure.csv": ("actes_measure", MEASURE_COLUMNS),
    "subject-info.csv": ("actes_subject", SUBJECT_COLUMNS),
}


def _check_header(path: Path, columns: dict[str, str]) -> None:
    if not path.exists():
        raise ValidationError(f"{path} mancante: eseguire prima vo2max.ingest_physionet actes")
    with path.open(encoding="utf-8") as f:
        header = f.readline().strip().split(",")
    if header != list(columns):
        raise ValidationError(f"{path.name}: colonne {header}, attese {list(columns)}")


def load_actes(raw_dir: Path = RAW_ACTES_DIR, warehouse_path: Path = WAREHOUSE_PATH) -> str:
    """Carica ACTES se i file sono nuovi o cambiati. Restituisce 'loaded' oppure 'unchanged'."""
    for name, (_, columns) in FILES.items():
        _check_header(raw_dir / name, columns)
    hashes = {name: sha256_file(raw_dir / name) for name in FILES}

    warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(warehouse_path))
    try:
        con.execute(DDL)
        known = {
            (r[0], r[1])
            for r in con.execute(
                "SELECT file_name, file_sha256 FROM bronze.file_log WHERE source = 'actes'"
            ).fetchall()
        }
        if all((name, h) in known for name, h in hashes.items()):
            log.info("ACTES: file invariati, niente da caricare")
            return "unchanged"

        run_id, now = uuid.uuid4().hex[:12], datetime.now(UTC)
        con.execute("BEGIN TRANSACTION")
        try:
            for name, (table, columns) in FILES.items():
                path = raw_dir / name
                con.execute(f"DELETE FROM bronze.{table}")  # fotografia completa: si sostituisce tutto
                row_number = ", row_number() OVER () AS _row_number" if table == "actes_measure" else ""
                con.execute(
                    f"INSERT INTO bronze.{table} "
                    f"SELECT *{row_number}, ?, ?, ?, ? "
                    "FROM read_csv(?, header=true, columns=?, auto_detect=false)",
                    [path.as_posix(), hashes[name], run_id, now, str(path), columns],
                )
                n = con.execute(f"SELECT count(*) FROM bronze.{table}").fetchone()[0]
                if n == 0:
                    raise ValidationError(f"{name} vuoto")
                con.execute(
                    "INSERT INTO bronze.file_log VALUES ('actes', ?, ?, ?, ?, ?)",
                    [name, hashes[name], n, run_id, now],
                )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
    except duckdb.Error as exc:
        raise ValidationError(f"ACTES: valori non convertibili ({exc.__class__.__name__})") from exc
    finally:
        con.close()
    log.info("ACTES: caricata la fotografia completa (run %s)", run_id)
    return "loaded"


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_actes()


if __name__ == "__main__":
    main()
