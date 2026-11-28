"""Ingestione delle fonti PhysioNet: download verificato con SHA256 nella cartella raw.

Per ogni fonte scarica i file dalla versione FISSATA del dataset, verifica l'impronta SHA256 di
ciascuno contro SHA256SUMS.txt pubblicato da PhysioNet e registra cosa è stato scaricato in un
manifest JSON (lineage). Le fonti sono righe di configurazione (SOURCES): aggiungerne una non
richiede codice nuovo, purché sia pubblicata su PhysioNet con il suo SHA256SUMS.txt.

Proprietà:
- Idempotente: un file già presente e integro non viene riscaricato.
- Atomico: si scarica in un file temporaneo (.part) e lo si rinomina solo dopo la verifica,
  così in data/raw non compare mai un file a metà o corrotto.
- Riproducibile: la versione di ogni dataset è fissata.

Uso (dalla cartella del progetto):  python -m vo2max.ingest_physionet [malaga|actes|all]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from vo2max.config import RAW_ACTES_DIR, RAW_MALAGA_DIR

CHECKSUMS_FILE = "SHA256SUMS.txt"
CHUNK_SIZE = 1024 * 1024  # 1 MB: memoria costante qualunque sia la dimensione del file
TIMEOUT_S = 60
USER_AGENT = "vo2max-smartwatch-pipeline/0.1"

log = logging.getLogger("ingest_physionet")


@dataclass(frozen=True)
class Source:
    name: str
    dataset: str
    version: str
    files: tuple[str, ...]
    raw_dir: Path

    @property
    def base_url(self) -> str:
        return f"https://physionet.org/files/{self.dataset}/{self.version}"

    @property
    def manifest_path(self) -> Path:
        return self.raw_dir / "_manifest.json"


SOURCES = {
    # Test massimali su tapis roulant, Università di Malaga (licenza PhysioNet Contributor Review)
    "malaga": Source(
        "malaga",
        "treadmill-exercise-cardioresp",
        "1.0.1",
        ("subject-info.csv", "test_measure.csv"),
        RAW_MALAGA_DIR,
    ),
    # Atleti adolescenti su cicloergometro, Guadalupa (licenza ODC-By 1.0)
    "actes": Source(
        "actes",
        "actes-cycloergometer-exercise",
        "1.0.0",
        ("subject-info.csv", "test_measure.csv"),
        RAW_ACTES_DIR,
    ),
}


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
    # urllib segue i redirect: alcuni dataset PhysioNet sono serviti da Amazon S3.
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    return urllib.request.urlopen(req, timeout=TIMEOUT_S)


def fetch_official_checksums(source: Source) -> dict[str, str]:
    """Scarica SHA256SUMS.txt della fonte e lo trasforma in {nome_file: impronta}."""
    with _open_url(f"{source.base_url}/{CHECKSUMS_FILE}") as resp:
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


def _load_manifest(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _save_manifest(path: Path, manifest: dict) -> None:
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def ingest(source_name: str = "malaga") -> dict:
    """Porta la cartella raw della fonte allo stato della versione fissata. Restituisce il manifest."""
    source = SOURCES[source_name]
    source.raw_dir.mkdir(parents=True, exist_ok=True)
    checksums = fetch_official_checksums(source)
    old_entries = _load_manifest(source.manifest_path).get("files", {})
    entries = {}

    for name in source.files:
        if name not in checksums:
            raise KeyError(f"{name} non è elencato in {CHECKSUMS_FILE}: la fonte è cambiata?")
        expected = checksums[name]
        dest = source.raw_dir / name
        url = f"{source.base_url}/{name}"

        if dest.exists() and sha256_file(dest) == expected:
            log.info("%s/%s: già presente e integro, salto", source.name, name)
            # Manteniamo la data del download originale: rieseguire non cambia il manifest.
            entry = old_entries.get(name) or {"downloaded_at": None}
        else:
            reason = "corrotto o diverso" if dest.exists() else "mancante"
            log.info("%s/%s: %s, scarico da %s", source.name, name, reason, url)
            download_verified(url, dest, expected)
            log.info("%s/%s: scaricato e verificato", source.name, name)
            entry = {"downloaded_at": datetime.now(UTC).isoformat(timespec="seconds")}

        entries[name] = {
            "url": url,
            "sha256": expected,
            "bytes": dest.stat().st_size,
            "downloaded_at": entry["downloaded_at"],
        }

    manifest = {
        "source": "PhysioNet",
        "dataset": source.dataset,
        "version": source.version,
        "checksums_url": f"{source.base_url}/{CHECKSUMS_FILE}",
        "files": entries,
    }
    _save_manifest(source.manifest_path, manifest)
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description="Scarica e verifica le fonti PhysioNet")
    parser.add_argument("source", nargs="?", default="all", choices=[*SOURCES, "all"])
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    names = list(SOURCES) if args.source == "all" else [args.source]
    try:
        for name in names:
            ingest(name)
    except Exception as exc:  # errore chiaro e codice di uscita != 0 per l'orchestratore
        log.error("Ingestione fallita: %s", exc)
        return 1
    log.info("Ingestione completata: %s", ", ".join(names))
    return 0


if __name__ == "__main__":
    sys.exit(main())
