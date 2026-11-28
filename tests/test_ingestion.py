import hashlib

import duckdb
import pytest

from vo2max.ingest_physionet import sha256_file
from vo2max.lab_simulator import SUCCESS_MARKER, delivered_tests, release_batch
from vo2max.load_actes import load_actes
from vo2max.load_bronze import ValidationError, load_new_tests
from vo2max.zenodo_catalog import to_row, update_catalog


def test_sha256_file_matches_hashlib(tmp_path):
    f = tmp_path / "x.bin"
    data = b"abc" * 1_000_000  # > 1 MB: verifica la lettura a blocchi
    f.write_bytes(data)
    assert sha256_file(f) == hashlib.sha256(data).hexdigest()


def test_lab_releases_in_batches_without_repeats(raw_dir, tmp_path):
    landing = tmp_path / "landing"
    first = release_batch(2, raw_dir, landing)
    second = release_batch(2, raw_dir, landing)
    third = release_batch(10, raw_dir, landing)
    assert len(first) == 2 and len(second) == 2 and len(third) == 1
    assert not set(first) & set(second)
    assert delivered_tests(landing) == set(first + second + third)
    assert release_batch(2, raw_dir, landing) == []  # archivio esaurito


def test_lab_order_is_deterministic(raw_dir, tmp_path):
    assert release_batch(3, raw_dir, tmp_path / "a") == release_batch(3, raw_dir, tmp_path / "b")


def test_bronze_load_is_incremental_and_idempotent(raw_dir, tmp_path):
    landing, wh, q = tmp_path / "landing", tmp_path / "wh.duckdb", tmp_path / "quarantine"
    release_batch(2, raw_dir, landing)
    r1 = load_new_tests(landing, wh, q)
    r2 = load_new_tests(landing, wh, q)  # nessun test nuovo
    release_batch(10, raw_dir, landing)
    r3 = load_new_tests(landing, wh, q)
    assert (r1.loaded, r2.loaded, r2.skipped, r3.loaded) == (2, 0, 2, 3)
    con = duckdb.connect(str(wh))
    n_bronze = con.execute("SELECT count(*) FROM bronze.malaga_measure").fetchone()[0]
    n_source = duckdb.execute(
        f"SELECT count(*) FROM read_csv('{(raw_dir / 'test_measure.csv').as_posix()}')"
    ).fetchone()[0]
    assert n_bronze == n_source  # niente duplicati, niente perdite
    assert con.execute("SELECT count(*) FROM bronze.run_log").fetchone()[0] == 3


def test_incomplete_delivery_is_ignored(raw_dir, tmp_path):
    landing, wh, q = tmp_path / "landing", tmp_path / "wh.duckdb", tmp_path / "quarantine"
    (test_id,) = release_batch(1, raw_dir, landing)
    (landing / test_id / SUCCESS_MARKER).unlink()  # consegna "a metà"
    assert load_new_tests(landing, wh, q).found == 0


def test_broken_file_goes_to_quarantine(raw_dir, tmp_path):
    landing, wh, q = tmp_path / "landing", tmp_path / "wh.duckdb", tmp_path / "quarantine"
    good, bad = release_batch(2, raw_dir, landing)
    (landing / bad / "measure.csv").write_text("time,Speed\n1,abc\n")  # schema sbagliato
    run = load_new_tests(landing, wh, q)
    assert (run.loaded, run.quarantined) == (1, 1)
    assert (q / bad / "_REASON.txt").exists() and not (landing / bad).exists()
    # rieseguire non ri-processa il test in quarantena
    assert load_new_tests(landing, wh, q).quarantined == 0


def test_actes_snapshot_is_idempotent_and_replaced_on_change(actes_dir, tmp_path):
    wh = tmp_path / "wh.duckdb"
    assert load_actes(actes_dir, wh) == "loaded"
    assert load_actes(actes_dir, wh) == "unchanged"  # stessi file: niente da fare
    con = duckdb.connect(str(wh))
    n_first = con.execute("SELECT count(*) FROM bronze.actes_measure").fetchone()[0]
    con.close()

    # nuova "versione" della fonte: un atleta in meno -> la fotografia viene sostituita, non sommata
    lines = (actes_dir / "test_measure.csv").read_text().splitlines()
    kept = [lines[0]] + [ln for ln in lines[1:] if not ln.startswith("2,")]
    (actes_dir / "test_measure.csv").write_text("\n".join(kept) + "\n")
    assert load_actes(actes_dir, wh) == "loaded"
    con = duckdb.connect(str(wh))
    n_second = con.execute("SELECT count(*) FROM bronze.actes_measure").fetchone()[0]
    assert 0 < n_second < n_first and n_second == len(kept) - 1


def test_actes_wrong_schema_is_rejected(actes_dir, tmp_path):
    (actes_dir / "subject-info.csv").write_text("ID,eta\n1,15\n")
    with pytest.raises(ValidationError):
        load_actes(actes_dir, tmp_path / "wh.duckdb")


def test_zenodo_record_parsing_and_upsert(tmp_path):
    rec = {
        "id": 123,
        "doi": "10.5281/zenodo.123",
        "metadata": {"title": "CPET data", "publication_date": "2026-01-15", "license": {"id": "cc-by-4.0"}},
        "files": [{"key": "data.xlsx"}, {"key": "readme.md"}],
        "links": {"self_html": "https://zenodo.org/records/123"},
    }
    row = to_row(rec)
    assert row["file_types"] == "md,xlsx" and row["license"] == "cc-by-4.0"
    db = tmp_path / "catalog.duckdb"
    assert update_catalog([rec], db) == (1, 0)
    assert update_catalog([rec], db) == (0, 1)  # idempotente
