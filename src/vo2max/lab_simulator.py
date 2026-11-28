"""Laboratorio simulato: rilascia i test di Malaga pochi alla volta nella cartella di arrivo.

Il dataset reale è un archivio unico (992 test). Per mettere alla prova una pipeline
incrementale lo trasformiamo in un flusso: a ogni esecuzione (= un "giorno" di laboratorio)
vengono consegnati i prossimi N test, ciascuno in una cartella:

    landing/malaga/<ID_test>/measure.csv   respiri del test (stesse colonne della fonte)
    landing/malaga/<ID_test>/subject.csv   riga dell'atleta (stesse colonne della fonte)
    landing/malaga/<ID_test>/_SUCCESS      scritto per ULTIMO: "consegna completa"

Il marcatore _SUCCESS è un pattern classico: chi legge ignora le cartelle senza marcatore,
quindi non può mai caricare un test consegnato a metà.

Il flusso è SIMULATO a partire da dati reali (va dichiarato). L'ordine di consegna è
deterministico (hash dell'ID), così due esecuzioni da zero producono la stessa sequenza.

Uso:  python -m vo2max.lab_simulator [--n 25]
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from vo2max.config import LAB_TESTS_PER_DAY, LANDING_MALAGA_DIR, RAW_MALAGA_DIR

log = logging.getLogger("lab_simulator")

SUCCESS_MARKER = "_SUCCESS"


def delivered_tests(landing_dir: Path) -> set[str]:
    """Test già consegnati (cartella con marcatore _SUCCESS)."""
    if not landing_dir.exists():
        return set()
    return {p.parent.name for p in landing_dir.glob(f"*/{SUCCESS_MARKER}")}


def release_batch(
    n: int = LAB_TESTS_PER_DAY,
    raw_dir: Path = RAW_MALAGA_DIR,
    landing_dir: Path = LANDING_MALAGA_DIR,
) -> list[str]:
    """Consegna i prossimi n test non ancora consegnati. Restituisce gli ID consegnati.

    Idempotente rispetto allo stato: lo "stato" è la cartella di arrivo stessa,
    quindi non serve un file di stato separato che potrebbe disallinearsi.
    """
    measure_csv = raw_dir / "test_measure.csv"
    subject_csv = raw_dir / "subject-info.csv"
    for f in (measure_csv, subject_csv):
        if not f.exists():
            raise FileNotFoundError(f"{f} mancante: eseguire prima vo2max.ingest_physionet malaga")

    landing_dir.mkdir(parents=True, exist_ok=True)
    already = delivered_tests(landing_dir)

    con = duckdb.connect()
    # all_varchar: il laboratorio consegna il file così com'è, senza reinterpretare i valori.
    con.execute("CREATE TABLE subject AS SELECT * FROM read_csv(?, all_varchar=true)", [str(subject_csv)])
    pending = [
        row[0]
        for row in con.execute("SELECT ID_test FROM subject ORDER BY md5(ID_test), ID_test").fetchall()
        if row[0] not in already
    ]
    batch = pending[:n]
    if not batch:
        log.info("Nessun test da consegnare: archivio esaurito (%d consegnati)", len(already))
        return []

    con.execute(
        "CREATE TABLE measure AS SELECT * FROM read_csv(?, all_varchar=true) WHERE ID_test IN "
        "(SELECT unnest(?::VARCHAR[]))",
        [str(measure_csv), batch],
    )

    day = datetime.now(UTC).isoformat(timespec="seconds")
    for test_id in batch:
        test_dir = landing_dir / test_id
        # Una consegna precedente interrotta (cartella senza _SUCCESS) viene rifatta da zero.
        if test_dir.exists():
            shutil.rmtree(test_dir)
        test_dir.mkdir()
        for table in ("measure", "subject"):
            out = (test_dir / f"{table}.csv").as_posix()
            con.execute(f"COPY (SELECT * FROM {table} WHERE ID_test = ?) TO '{out}' (HEADER)", [test_id])
        (test_dir / SUCCESS_MARKER).write_text(
            json.dumps({"delivered_at": day, "simulated": True}) + "\n", encoding="utf-8"
        )

    log.info(
        "Consegnati %d test (totale %d / %d)",
        len(batch),
        len(already) + len(batch),
        len(already) + len(pending),
    )
    return batch


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--n", type=int, default=LAB_TESTS_PER_DAY, help="test da consegnare")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    release_batch(args.n)


if __name__ == "__main__":
    main()
