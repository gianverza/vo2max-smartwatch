"""Percorsi e parametri del progetto, in un solo posto.

Ogni valore si può sovrascrivere con una variabile d'ambiente: così la stessa pipeline gira
sul PC, in Docker e in CI (dove i test usano cartelle temporanee) senza cambiare codice.
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("VO2_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
DATA_DIR = Path(os.environ.get("VO2_DATA_DIR", PROJECT_ROOT / "data"))

RAW_MALAGA_DIR = DATA_DIR / "raw" / "malaga"  # copia della fonte ufficiale (verificata)
RAW_ACTES_DIR = DATA_DIR / "raw" / "actes"  # seconda fonte: adolescenti su cicloergometro
LANDING_MALAGA_DIR = DATA_DIR / "landing" / "malaga"  # dove il "laboratorio" deposita i test
QUARANTINE_DIR = DATA_DIR / "quarantine" / "malaga"  # test rotti, messi da parte
WAREHOUSE_PATH = Path(os.environ.get("VO2_WAREHOUSE", DATA_DIR / "warehouse.duckdb"))
# Catalogo Zenodo in un file separato: DuckDB ammette un solo processo che scrive per file,
# così il job settimanale di Zenodo non può bloccare quello giornaliero del laboratorio.
CATALOG_PATH = Path(os.environ.get("VO2_CATALOG", DATA_DIR / "catalog.duckdb"))

DBT_PROJECT_DIR = PROJECT_ROOT / "dbt"
DASHBOARD_DATA_PATH = PROJECT_ROOT / "dashboard" / "dashboard_data.json"

# Quanti test rilascia il laboratorio simulato a ogni "giorno" (= ogni esecuzione).
LAB_TESTS_PER_DAY = int(os.environ.get("VO2_LAB_TESTS_PER_DAY", "25"))
# Cadenza del "giorno" in formato cron. Default: ogni giorno alle 6. Per una demo: "* * * * *".
LAB_SCHEDULE_CRON = os.environ.get("VO2_LAB_SCHEDULE_CRON", "0 6 * * *")
ZENODO_SCHEDULE_CRON = os.environ.get("VO2_ZENODO_SCHEDULE_CRON", "0 7 * * 1")
