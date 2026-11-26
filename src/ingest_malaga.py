"""Ingestione della fonte Malaga (PhysioNet) nello strato bronze.

Scarica i file del dataset dalla fonte ufficiale, verifica l'impronta SHA256 di ciascuno
contro SHA256SUMS.txt pubblicato da PhysioNet e registra cosa è stato scaricato in un
manifest JSON (lineage).

Proprietà:
- Idempotente: un file già presente e integro non viene riscaricato.
- Atomico: si scarica in un file temporaneo (.part) e lo si rinomina solo dopo la verifica,
  così in data/raw non compare mai un file a metà o corrotto.
- Riproducibile: la versione del dataset è fissata (VERSION).

Uso (dalla cartella del progetto):  python src/ingest_malaga.py
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DATASET = "treadmill-exercise-cardioresp"
VERSION = "1.0.1"
BASE_URL = f"https://physionet.org/files/{DATASET}/{VERSION}"
FILES = ["subject-info.csv", "test_measure.csv"]
CHECKSUMS_FILE = "SHA256SUMS.txt"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "malaga"
MANIFEST_PATH = RAW_DIR / "_manifest.json"

CHUNK_SIZE = 1024 * 1024  # 1 MB: memoria costante qualunque sia la dimensione del file
TIMEOUT_S = 60
USER_AGENT = "vo2max-smartwatch-pipeline/0.1"

log = logging.getLogger("ingest_malaga")


class ChecksumMismatch(Exception):
    """L'impronta del file scaricato non coincide con quella ufficiale."""


def sha256_file(path: Path) -> str:
    """Impronta SHA256 (esadecimale minuscolo) di un file, letto a blocchi."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(CHUNK_SIZE):
            h.update(chunk)
    return h.hexdigest()


def _open_url(url: str):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    return urllib.request.urlopen(req, timeout=TIMEOUT_S)


def fetch_official_checksums() -> dict[str, str]:
    """Scarica SHA256SUMS.txt e lo trasforma in {nome_file: impronta}."""
    with _open_url(f"{BASE_URL}/{CHECKSUMS_FILE}") as resp:
        text = resp.read().decode("utf-8")
    checksums = {}
    for line in text.splitlines():
        if line.strip():
            digest, name = line.split(maxsplit=1)
            checksums[name.strip()] = digest.lower()
    return checksums


def download_verified(url: str, dest: Path, expected_sha256: str) -> None:
    """Scarica url in dest solo se l'impronta coincide; altrimenti non lascia nulla."""
    tmp = dest.with_name(dest.name + ".part")
    h = hashlib.sha256()
    try:
        with _open_url(url) as resp, tmp.open("wb") as out:
            # Calcoliamo l'impronta mentre scriviamo: una sola passata sui dati.
            while chunk := resp.read(CHUNK_SIZE):
                out.write(chunk)
                h.update(chunk)
        actual = h.hexdigest()
        if actual != expected_sha256:
            raise ChecksumMismatch(f"{dest.name}: atteso {expected_sha256}, ottenuto {actual}")
        os.replace(tmp, dest)  # rinomina atomica: dest è o il vecchio file o quello nuovo verificato
    finally:
        tmp.unlink(missing_ok=True)


def load_manifest() -> dict:
    if MANIFEST_PATH.exists():
        return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    return {}


def save_manifest(manifest: dict) -> None:
    tmp = MANIFEST_PATH.with_name(MANIFEST_PATH.name + ".part")
    tmp.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, MANIFEST_PATH)


def ingest() -> dict:
    """Porta data/raw/malaga allo stato della versione VERSION. Restituisce il manifest."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    checksums = fetch_official_checksums()
    old_entries = load_manifest().get("files", {})
    entries = {}

    for name in FILES:
        if name not in checksums:
            raise KeyError(f"{name} non è elencato in {CHECKSUMS_FILE}: la fonte è cambiata?")
        expected = checksums[name]
        dest = RAW_DIR / name
        url = f"{BASE_URL}/{name}"

        if dest.exists() and sha256_file(dest) == expected:
            log.info("%s: già presente e integro, salto", name)
            # Manteniamo la data del download originale: rieseguire non cambia il manifest.
            entry = old_entries.get(name) or {"downloaded_at": None}
        else:
            reason = "corrotto o diverso" if dest.exists() else "mancante"
            log.info("%s: %s, scarico da %s", name, reason, url)
            download_verified(url, dest, expected)
            log.info("%s: scaricato e verificato", name)
            entry = {"downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}

        entries[name] = {
            "url": url,
            "sha256": expected,
            "bytes": dest.stat().st_size,
            "downloaded_at": entry["downloaded_at"],
        }

    manifest = {
        "source": "PhysioNet",
        "dataset": DATASET,
        "version": VERSION,
        "checksums_url": f"{BASE_URL}/{CHECKSUMS_FILE}",
        "files": entries,
    }
    save_manifest(manifest)
    return manifest


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        ingest()
    except Exception as exc:  # errore chiaro e codice di uscita != 0 per l'orchestratore
        log.error("Ingestione fallita: %s", exc)
        return 1
    log.info("Ingestione completata: %s", MANIFEST_PATH.relative_to(PROJECT_ROOT))
    return 0


if __name__ == "__main__":
    sys.exit(main())
