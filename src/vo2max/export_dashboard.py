"""Esporta dal gold i numeri della dashboard in un JSON (solo aggregati e valori derivati).

Nessun dato grezzo e nessun identificativo esce da qui: la licenza PhysioNet vieta di
ridistribuire i dati originali. Il grafico a dispersione usa solo coppie
(VO2 max misurato, VO2 max stimato, sesso) arrotondate, senza ID né età.

Uso:  python -m vo2max.export_dashboard
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from vo2max.config import CATALOG_PATH, DASHBOARD_DATA_PATH, WAREHOUSE_PATH

log = logging.getLogger("export_dashboard")


def _rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict]:
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def _one(con, sql: str) -> dict:
    rows = _rows(con, sql)
    return rows[0] if rows else {}


ERROR_STATS = """
    count(*)                                         AS n,
    round(avg(error), 2)                             AS bias,
    round(avg(abs_error), 2)                         AS mae
"""


def build(con: duckdb.DuckDBPyConnection) -> dict:
    data: dict = {"generated_at": datetime.now(UTC).isoformat(timespec="seconds")}

    data["totals"] = _one(
        con,
        """
        SELECT
            (SELECT count(*) FROM silver.silver_subject WHERE source = 'malaga') AS tests,
            (SELECT count(DISTINCT athlete_id) FROM silver.silver_subject
             WHERE source = 'malaga') AS athletes,
            (SELECT count(*) FROM silver.silver_measure WHERE source = 'malaga') AS breaths,
            (SELECT count(*) FROM silver.silver_quarantine_tests) AS quarantined,
            (SELECT count(*) FROM gold.gold_vo2max_measured WHERE source = 'malaga') AS measured,
            (SELECT count(*) FROM gold.gold_vo2max_comparison) AS estimated,
            (SELECT sum(n_hr_removed) FROM silver.silver_test_summary) AS hr_artifacts_removed,
            (SELECT count(*) FROM silver.silver_subject) AS tests_all_sources,
            (SELECT count(DISTINCT source) FROM silver.silver_subject) AS sources
    """,
    )
    # Seconda fonte: adolescenti su cicloergometro, sport noto atleta per atleta.
    data["actes"] = {
        "by_sport": _rows(con, "SELECT * FROM gold.gold_actes_by_sport"),
        "tests": _one(con, "SELECT count(*) AS n FROM silver.silver_subject WHERE source = 'actes'")["n"],
        "beats": _one(con, "SELECT count(*) AS n FROM silver.silver_measure WHERE source = 'actes'")["n"],
    }
    data["quarantine_reasons"] = _rows(
        con,
        """
        SELECT reason, count(*) AS n FROM silver.silver_quarantine_tests GROUP BY reason ORDER BY n DESC
    """,
    )
    data["not_estimable"] = _rows(
        con,
        """
        SELECT not_estimable_reason AS reason, count(*) AS n
        FROM gold.gold_vo2max_estimated WHERE not_estimable_reason IS NOT NULL
        GROUP BY 1 ORDER BY n DESC
    """,
    )

    data["accuracy"] = _one(
        con,
        """
        SELECT
            count(*)                                                AS n,
            round(avg(error), 2)                                    AS bias,
            round(avg(abs_error), 2)                                AS mae,
            round(sqrt(avg(error * error)), 2)                      AS rmse,
            round(corr(vo2max_est, vo2max_lab), 3)                  AS r,
            round(avg(abs(pct_error)), 1)                           AS mape,
            round(100.0 * avg(CASE WHEN abs_error <= 5 THEN 1 ELSE 0 END), 1)  AS pct_within_5,
            round(100.0 * avg(CASE WHEN error > 0 THEN 1 ELSE 0 END), 1)       AS pct_overestimated,
            round(avg(vo2max_lab), 1)                               AS mean_lab,
            round(avg(vo2max_est), 1)                               AS mean_est
        FROM gold.gold_vo2max_comparison
    """,
    )
    data["scatter"] = [
        [round(r["lab"], 1), round(r["est"], 1), r["sex"]]
        for r in _rows(
            con,
            """
            SELECT vo2max_lab AS lab, vo2max_est AS est, sex
            FROM gold.gold_vo2max_comparison ORDER BY md5(test_id)  -- ordine fisso ma non rivelatore
        """,
        )
    ]
    data["by_fitness"] = _rows(
        con,
        f"""
        SELECT fitness_level AS level, {ERROR_STATS}, round(avg(vo2max_lab), 1) AS mean_lab
        FROM gold.gold_vo2max_comparison GROUP BY 1
        ORDER BY CASE fitness_level WHEN 'basso' THEN 1 WHEN 'medio' THEN 2 ELSE 3 END
    """,
    )
    data["by_sex"] = _rows(
        con,
        f"""
        SELECT sex, {ERROR_STATS}, round(avg(vo2max_lab), 1) AS mean_lab
        FROM gold.gold_vo2max_comparison GROUP BY 1 ORDER BY 1
    """,
    )
    data["by_age"] = _rows(
        con,
        f"""
        SELECT age_group, {ERROR_STATS}, round(avg(hrmax_pred_minus_real), 1) AS hrmax_error
        FROM gold.gold_vo2max_comparison GROUP BY 1
        ORDER BY CASE age_group WHEN '<20' THEN 1 WHEN '20-29' THEN 2 WHEN '30-39' THEN 3 ELSE 4 END
    """,
    )
    data["sensitivity"] = _one(
        con,
        """
        SELECT
            round(avg(error), 2) AS bias_main,        round(avg(abs_error), 2) AS mae_main,
            round(avg(error_grade1), 2) AS bias_grade1, round(avg(abs(error_grade1)), 2) AS mae_grade1,
            round(avg(error_fox), 2) AS bias_fox,       round(avg(abs(error_fox)), 2) AS mae_fox,
            round(avg(abs(hrmax_pred_minus_real)), 1)  AS hrmax_abs_error
        FROM gold.gold_vo2max_comparison
    """,
    )
    data["acsm_check"] = _rows(con, "SELECT * FROM gold.gold_acsm_check ORDER BY speed_kmh")

    data["lab_methods"] = _one(
        con,
        """
        SELECT
            count(*)                                                          AS n,
            round(avg(vo2max_breath_max), 2)                                  AS breath_max,
            round(avg(vo2max_breaths_15), 2)                                  AS breaths_15,
            round(avg(vo2max_seconds_30), 2)                                  AS seconds_30,
            round(avg(vo2max_last_10), 2)                                     AS last_10,
            round(median(vo2max_breath_max - vo2max_seconds_30), 2)           AS median_gap_breath,
            round(quantile_cont(vo2max_breath_max - vo2max_seconds_30, 0.9), 2) AS p90_gap_breath,
            round(max(vo2max_breath_max - vo2max_seconds_30), 2)              AS max_gap_breath,
            round(median(vo2max_seconds_30 - vo2max_last_10), 2)              AS median_gap_last10,
            round(100.0 * avg(CASE WHEN greatest(vo2max_breath_max, vo2max_breaths_15,
                  vo2max_seconds_30, vo2max_last_10) - least(vo2max_breath_max, vo2max_breaths_15,
                  vo2max_seconds_30, vo2max_last_10) >= 3 THEN 1 ELSE 0 END), 1) AS pct_spread_3
        FROM gold.gold_vo2max_measured WHERE source = 'malaga'
    """,
    )

    data["sports"] = _rows(
        con,
        """
        SELECT sport, sesso, livello, n_atleti, vo2max_basso, vo2max_alto, tipo_valore, ergometro,
               fonte, doi, pmid, pct_sotto, pct_dentro, pct_sopra
        FROM gold.gold_sport_comparison
    """,
    )
    data["lab_distribution"] = _rows(
        con,
        """
        SELECT sex, count(*) AS n,
               round(quantile_cont(vo2max_lab, 0.10), 1) AS p10,
               round(quantile_cont(vo2max_lab, 0.25), 1) AS q1,
               round(median(vo2max_lab), 1)              AS median,
               round(quantile_cont(vo2max_lab, 0.75), 1) AS q3,
               round(quantile_cont(vo2max_lab, 0.90), 1) AS p90
        FROM gold.gold_vo2max_measured WHERE source = 'malaga' GROUP BY sex ORDER BY sex DESC
    """,
    )

    data["runs"] = _rows(
        con,
        """
        SELECT strftime(started_at, '%Y-%m-%d %H:%M') AS started, found, loaded, quarantined, skipped
        FROM bronze.run_log ORDER BY started_at DESC LIMIT 15
    """,
    )
    return data


def add_catalog(data: dict, catalog_path: Path = CATALOG_PATH) -> None:
    if not catalog_path.exists():
        data["zenodo"] = {"datasets": 0, "latest": []}
        return
    con = duckdb.connect(str(catalog_path), read_only=True)
    try:
        data["zenodo"] = {
            "datasets": con.execute("SELECT count(*) FROM zenodo.datasets").fetchone()[0],
            "latest": _rows(
                con,
                """
                SELECT strftime(publication_date, '%Y-%m-%d') AS date, title, license, url
                FROM zenodo.datasets ORDER BY publication_date DESC NULLS LAST LIMIT 5
            """,
            ),
        }
    finally:
        con.close()


def export(
    warehouse_path: Path = WAREHOUSE_PATH,
    out_path: Path = DASHBOARD_DATA_PATH,
    catalog_path: Path = CATALOG_PATH,
) -> dict:
    con = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        data = build(con)
    finally:
        con.close()
    add_catalog(data, catalog_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(data, indent=1, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    log.info("Dati dashboard scritti in %s", out_path)
    if TEMPLATE_PATH.exists():
        render_html(data, out_path.with_name("index.html"))
    return data


TEMPLATE_PATH = Path(__file__).resolve().parents[2] / "dashboard" / "template.html"
MAIN_MARKER = '<main class="page">'


def render_fragment(data: dict, template_path: Path = TEMPLATE_PATH) -> str:
    """Il modello con i dati inseriti: un solo file, nessuna richiesta di rete per i dati."""
    payload = json.dumps(data, ensure_ascii=False, default=str).replace("</", "<\\/")
    return template_path.read_text(encoding="utf-8").replace("__DASHBOARD_DATA__", payload)


def render_html(data: dict, out_html: Path, template_path: Path = TEMPLATE_PATH) -> None:
    """Pagina completa (apribile con doppio clic o da GitHub Pages)."""
    fragment = render_fragment(data, template_path)
    head, body = fragment.split(MAIN_MARKER, 1)
    page = (
        '<!doctype html>\n<html lang="it">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">\n'
        f"{head}</head>\n<body>\n{MAIN_MARKER}{body}</body>\n</html>\n"
    )
    out_html.write_text(page, encoding="utf-8")
    log.info("Dashboard scritta in %s", out_html)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    export()


if __name__ == "__main__":
    main()
