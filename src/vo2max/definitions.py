"""Orchestrazione con Dagster: la pipeline come grafo di asset, con pianificazioni.

Asset = un dato prodotto dalla pipeline (file, tabella, JSON). Dagster sa da cosa dipende
ognuno, li esegue nell'ordine giusto, tiene lo storico delle esecuzioni e mostra tutto in
un'interfaccia web.

    malaga_source_files -> lab_delivery -> bronze_malaga ─┐
    actes_source_files  -> bronze_actes (fotografia) ─────┴-> dbt_silver_gold -> dashboard_data
    zenodo_catalog (indipendente, settimanale)

Avvio locale:  dagster dev   (poi http://localhost:3000)

dbt viene lanciato come comando (`dbt build`) invece che con l'integrazione dagster-dbt:
quest'ultima non era installabile con le versioni del progetto (Python 3.14, dagster 1.13).
"""

# Niente "from __future__ import annotations" qui: Dagster legge le annotazioni di tipo
# (es. context: dg.AssetExecutionContext) a runtime e non le riconosce se sono stringhe.

import os
import subprocess
import sys
from pathlib import Path

import dagster as dg

from vo2max import (
    export_dashboard,
    ingest_physionet,
    lab_simulator,
    load_actes,
    load_bronze,
    zenodo_catalog,
)
from vo2max.config import (
    DBT_PROJECT_DIR,
    LAB_SCHEDULE_CRON,
    LAB_TESTS_PER_DAY,
    PROJECT_ROOT,
    WAREHOUSE_PATH,
    ZENODO_SCHEDULE_CRON,
)


@dg.asset(group_name="ingestione", description="File ufficiali PhysioNet (Malaga) verificati con SHA256.")
def malaga_source_files(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    manifest = ingest_physionet.ingest("malaga")
    return dg.MaterializeResult(metadata={name: f["sha256"][:12] for name, f in manifest["files"].items()})


@dg.asset(group_name="ingestione", description="File ufficiali PhysioNet (ACTES) verificati con SHA256.")
def actes_source_files(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    manifest = ingest_physionet.ingest("actes")
    return dg.MaterializeResult(metadata={name: f["sha256"][:12] for name, f in manifest["files"].items()})


@dg.asset(
    group_name="bronze",
    deps=[actes_source_files],
    description="Seconda fonte: fotografia completa, ricaricata solo se i file cambiano.",
)
def bronze_actes(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    return dg.MaterializeResult(metadata={"esito": load_actes.load_actes()})


@dg.asset(
    group_name="ingestione",
    deps=[malaga_source_files],
    description="Laboratorio simulato: consegna i prossimi test nella cartella di arrivo.",
)
def lab_delivery(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    batch = lab_simulator.release_batch(LAB_TESTS_PER_DAY)
    delivered = len(lab_simulator.delivered_tests(lab_simulator.LANDING_MALAGA_DIR))
    return dg.MaterializeResult(metadata={"consegnati_oggi": len(batch), "consegnati_totale": delivered})


@dg.asset(
    group_name="bronze",
    deps=[lab_delivery],
    description="Caricamento incrementale e idempotente in DuckDB, con quarantena.",
)
def bronze_malaga(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    run = load_bronze.load_new_tests()
    return dg.MaterializeResult(
        metadata={
            "run_id": run.run_id,
            "trovati": run.found,
            "caricati": run.loaded,
            "quarantena": run.quarantined,
            "gia_presenti": run.skipped,
        }
    )


@dg.asset(
    group_name="trasformazioni",
    deps=[bronze_malaga, bronze_actes],
    description="dbt build: modelli silver e gold + tutti i test di qualità.",
)
def dbt_silver_gold(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    # dbt dello stesso virtualenv di Dagster; stesso database di Python (VO2_WAREHOUSE).
    dbt_exe = str(Path(sys.executable).with_name("dbt"))
    cmd = [dbt_exe, "build", "--project-dir", str(DBT_PROJECT_DIR), "--profiles-dir", str(DBT_PROJECT_DIR)]
    env = {**os.environ, "VO2_WAREHOUSE": str(WAREHOUSE_PATH), "PYTHONIOENCODING": "utf-8"}
    proc = subprocess.run(cmd, cwd=PROJECT_ROOT, env=env, capture_output=True, text=True, encoding="utf-8")
    context.log.info(proc.stdout[-4000:])
    if proc.returncode != 0:
        raise dg.Failure(description="dbt build fallito", metadata={"output": proc.stdout[-4000:]})
    summary = next((line for line in proc.stdout.splitlines() if "Done." in line), "")
    return dg.MaterializeResult(metadata={"dbt": summary.strip()})


@dg.asset(
    group_name="dashboard",
    deps=[dbt_silver_gold],
    description="Numeri aggregati per la dashboard (nessun dato grezzo).",
)
def dashboard_data(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    data = export_dashboard.export()
    acc = data.get("accuracy", {})
    return dg.MaterializeResult(
        metadata={"test_stimati": acc.get("n"), "errore_medio_assoluto": acc.get("mae")}
    )


@dg.asset(
    group_name="catalogo",
    description="Catalogo settimanale dei nuovi dataset aperti su Zenodo (solo metadati).",
)
def zenodo_datasets(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    new, known = zenodo_catalog.update_catalog(zenodo_catalog.fetch_records())
    return dg.MaterializeResult(metadata={"nuovi": new, "gia_noti": known})


daily_lab_job = dg.define_asset_job(
    "giornata_di_laboratorio",
    selection=dg.AssetSelection.assets(
        malaga_source_files,
        lab_delivery,
        bronze_malaga,
        actes_source_files,
        bronze_actes,
        dbt_silver_gold,
        dashboard_data,
    ),
    description="Un 'giorno': nuovi test (+ verifica ACTES) -> bronze -> silver/gold -> dashboard.",
)
zenodo_job = dg.define_asset_job("catalogo_zenodo", selection=dg.AssetSelection.assets(zenodo_datasets))

defs = dg.Definitions(
    assets=[
        malaga_source_files,
        lab_delivery,
        bronze_malaga,
        actes_source_files,
        bronze_actes,
        dbt_silver_gold,
        dashboard_data,
        zenodo_datasets,
    ],
    jobs=[daily_lab_job, zenodo_job],
    schedules=[
        dg.ScheduleDefinition(job=daily_lab_job, cron_schedule=LAB_SCHEDULE_CRON),
        dg.ScheduleDefinition(job=zenodo_job, cron_schedule=ZENODO_SCHEDULE_CRON),
    ],
)
