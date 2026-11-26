"""Connettore API Zenodo: cataloga nuovi dataset aperti di test cardiopolmonari.

Ogni settimana interroga l'API pubblica di Zenodo e registra i METADATI dei dataset trovati
(titolo, DOI, licenza, formati dei file) in zenodo.datasets. Non scarica né carica
i dati: ogni dataset ha un formato diverso e richiede un adattatore scritto a mano.
Il catalogo serve a scoprire nuove fonti, non a ingerirle alla cieca.

Idempotente: un dataset già noto viene aggiornato (last_seen_at), non duplicato;
first_seen_at dice quando è comparso per la prima volta.

Uso:  python -m vo2max.zenodo_catalog
"""

from __future__ import annotations

import json
import logging
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from vo2max.config import CATALOG_PATH

log = logging.getLogger("zenodo_catalog")

API_URL = "https://zenodo.org/api/records"
QUERY = (
    '"cardiopulmonary exercise test" OR "cardiopulmonary exercise testing" '
    'OR "VO2max" OR "VO2 max" OR "maximal oxygen uptake"'
)
PAGE_SIZE = 25  # massimo consentito dall'API senza autenticazione
TIMEOUT_S = 60
USER_AGENT = "vo2max-smartwatch-pipeline/0.1"

DDL = """
CREATE SCHEMA IF NOT EXISTS zenodo;
CREATE TABLE IF NOT EXISTS zenodo.datasets (
    record_id BIGINT PRIMARY KEY,
    doi VARCHAR,
    title VARCHAR,
    publication_date DATE,
    license VARCHAR,
    file_types VARCHAR,
    n_files INTEGER,
    url VARCHAR,
    first_seen_at TIMESTAMPTZ,
    last_seen_at TIMESTAMPTZ
);
"""


def fetch_records(query: str = QUERY, size: int = PAGE_SIZE) -> list[dict]:
    """Ultimi dataset pubblicati che corrispondono alla ricerca (una pagina)."""
    params = urllib.parse.urlencode({"q": query, "type": "dataset", "sort": "mostrecent", "size": size})
    req = urllib.request.Request(f"{API_URL}?{params}", headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return payload.get("hits", {}).get("hits", [])


def to_row(rec: dict) -> dict:
    """Estrae dal JSON di Zenodo solo i campi che ci interessano."""
    md = rec.get("metadata", {})
    files = rec.get("files", []) or []
    types = sorted({Path(f.get("key", "")).suffix.lower().lstrip(".") for f in files} - {""})
    lic = md.get("license") or {}
    return {
        "record_id": int(rec["id"]),
        "doi": rec.get("doi") or md.get("doi"),
        "title": md.get("title"),
        "publication_date": md.get("publication_date"),
        "license": lic.get("id") if isinstance(lic, dict) else str(lic),
        "file_types": ",".join(types),
        "n_files": len(files),
        "url": (rec.get("links") or {}).get("self_html") or f"https://zenodo.org/records/{rec['id']}",
    }


def update_catalog(records: list[dict], warehouse_path: Path = CATALOG_PATH) -> tuple[int, int]:
    """Inserisce i nuovi dataset e aggiorna quelli noti. Restituisce (nuovi, già noti)."""
    now = datetime.now(UTC)
    rows = [to_row(r) for r in records]
    warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(warehouse_path))
    try:
        con.execute(DDL)
        known = {r[0] for r in con.execute("SELECT record_id FROM zenodo.datasets").fetchall()}
        new = 0
        for row in rows:
            if row["record_id"] in known:
                con.execute(
                    "UPDATE zenodo.datasets SET title=?, license=?, file_types=?, n_files=?, "
                    "last_seen_at=? WHERE record_id=?",
                    [row["title"], row["license"], row["file_types"], row["n_files"], now, row["record_id"]],
                )
            else:
                con.execute(
                    "INSERT INTO zenodo.datasets VALUES (?, ?, ?, TRY_CAST(? AS DATE), ?, ?, ?, ?, ?, ?)",
                    [
                        row["record_id"],
                        row["doi"],
                        row["title"],
                        row["publication_date"],
                        row["license"],
                        row["file_types"],
                        row["n_files"],
                        row["url"],
                        now,
                        now,
                    ],
                )
                new += 1
    finally:
        con.close()
    return new, len(rows) - new


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    new, known = update_catalog(fetch_records())
    log.info("Catalogo Zenodo: %d nuovi dataset, %d già noti", new, known)


if __name__ == "__main__":
    main()
