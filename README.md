# Cosa c'è davvero dietro il VO2 max del tuo smartwatch?

[![CI](https://github.com/gianverza/vo2max-smartwatch/actions/workflows/ci.yml/badge.svg)](https://github.com/gianverza/vo2max-smartwatch/actions/workflows/ci.yml)

**L'ho chiesto a 575.087 respiri.**

Gli orologi sportivi mostrano un "VO2 max" senza misurare un solo respiro: lo stimano da battiti e velocità.
In laboratorio, invece, il VO2 max si misura con un analizzatore di gas durante un test a sforzo massimale.

Questo progetto prende **992 test massimali reali** (Università di Malaga, 857 atleti, 2008–2018), ricostruisce
su ognuno la stima "tipo smartwatch" usando solo la parte facile del test, come farebbe un orologio, e la confronta
con il valore misurato. Il tutto con una pipeline di dati incrementale, testata e orchestrata.
Una seconda fonte (18 atleti adolescenti su cicloergometro, sport noto) entra nello stesso schema e mostra come la
pipeline accoglie dati con forma diversa: battiti invece di respiri, watt invece di km/h.

> La stima ricostruisce il **metodo** con formule scientifiche pubblicate (ACSM, Tanaka), non l'algoritmo
> proprietario di un marchio.

## Risultati

| | |
|---|---|
| Test analizzati | 992 (11 in quarantena: VO2 mai registrato) |
| Test con stima calcolabile | 745 |
| Errore medio (stima − laboratorio) | **+7,0 mL/kg/min**: la stima sovrastima nel 75% dei test |
| Errore medio assoluto | **10,0 mL/kg/min** (22% del valore) |
| Correlazione stima–laboratorio | 0,27 |

- **Per chi sbaglia di più:** per i meno allenati (+13,4 mL/kg/min) molto più che per i più allenati (+1,5).
- **Da dove nasce l'errore:** già il primo passaggio, l'equazione ACSM che ricava l'ossigeno dalla velocità,
  attribuisce più ossigeno di quello misurato: +3 a 8 km/h, +9 a 15 km/h. Nella rampa il consumo di ossigeno non
  fa in tempo a stabilizzarsi.
- **Anche il valore di laboratorio va calcolato:** sugli stessi respiri, quattro metodi (respiro singolo massimo,
  media di 15 respiri, media di 30 secondi, ultimi 10 respiri) danno valori diversi. Nel 45% dei test la scelta
  del metodo sposta il risultato di 3 mL/kg/min o più.
- **Confronto con gli sport:** il 95% degli uomini del dataset sta sotto la fascia dei calciatori professionisti
  (62–64 mL/kg/min, Tønnessen et al. 2013): sono soprattutto amatori, proprio il pubblico degli smartwatch.
  I valori di riferimento (calcio, ciclismo, triathlon, corsa) sono in [`dbt/seeds/sport_reference.csv`](dbt/seeds/sport_reference.csv),
  ognuno con DOI o PMID.
- **Seconda fonte (ACTES):** adolescenti misurati su cicloergometro, mediana 52 mL/kg/min nel triathlon (2 atleti),
  41,5 nel kayak (6), 35,0 nella scherma (10). Campioni piccoli: valgono come esempio, non come riferimento.

**[Apri la dashboard →](https://gianverza.github.io/vo2max-smartwatch/dashboard/)** (generata dalla pipeline:
[`dashboard/index.html`](dashboard/index.html))

## Architettura

```mermaid
flowchart LR
    P[PhysioNet Malaga<br/>v1.0.1] -->|download + SHA256| R[data/raw]
    R -->|laboratorio simulato<br/>N test al giorno| L[data/landing<br/>una cartella per test + _SUCCESS]
    L -->|caricamento incrementale| B[(bronze<br/>DuckDB)]
    L -.->|file non validi| Q[data/quarantine]
    A[PhysioNet ACTES<br/>v1.0.0] -->|download + SHA256<br/>fotografia completa| B
    B -->|dbt incrementale| S[(silver<br/>schema comune, pulizia)]
    S -->|dbt| G[(gold<br/>VO2 max, stima, errore)]
    G --> D[dashboard]
    Z[API Zenodo] -->|settimanale, solo metadati| C[(catalogo)]
```

| Strato | Cosa contiene | Scelte chiave |
|---|---|---|
| **Fonti** | `ingest_physionet.py` | Una configurazione per fonte; versione del dataset fissata; ogni file verificato contro `SHA256SUMS.txt`; download atomico (`.part` + rename); manifest con la lineage |
| **Arrivo** | `lab_simulator.py` | Il flusso è **simulato a partire da dati reali**: a ogni "giorno" vengono consegnati i prossimi N test. Il marcatore `_SUCCESS`, scritto per ultimo, impedisce di leggere consegne a metà |
| **Bronze** | `load_bronze.py` | Valori invariati + metadati (file, impronta, run, ora). Schema validato con tipi espliciti; un test per transazione; registro che rende il caricamento **idempotente**; i file rotti vanno in **quarantena** senza fermare la pipeline |
| **Bronze ACTES** | `load_actes.py` | Fonte piccola e chiusa: **fotografia completa**, ricaricata solo se l'impronta dei file cambia, sostituita in una transazione |
| **Silver** | `dbt/models/silver` | **Schema comune** alle due fonti (un adattatore per fonte: RR → FC, L/min → mL/min, velocità o potenza). Modello **incrementale** (solo le righe nuove). Filtri di plausibilità; artefatti di FC rimossi (scarto > 20% dalla mediana locale); fasi del test (fine sforzo, recupero escluso); quarantena di qualità (test senza VO2) |
| **Gold** | `dbt/models/gold` | VO2 max misurato con 4 metodi; stima tipo smartwatch; confronto; diagnosi dell'equazione ACSM; posizione rispetto agli sport |
| **Riferimento** | `dbt/seeds` | Valori di VO2 max per sport curati a mano da studi pubblicati (seed dbt versionato, con test sulla tracciabilità delle fonti) |
| **Orchestrazione** | `definitions.py` | Dagster: grafo di asset, job giornaliero "giornata di laboratorio", job settimanale Zenodo, cadenza configurabile |

**Test:** 31 controlli dbt a ogni esecuzione (chiavi, valori ammessi, range plausibili, coerenza matematica tra
metodi, nessun test in quarantena nel gold, ogni valore di riferimento con una fonte rintracciabile) e una suite pytest che esegue l'intera pipeline su **dati sintetici**:
i test non usano mai i dati reali, che non possono essere ridistribuiti.

## Come eseguirlo

Requisiti: Python 3.12+ (sviluppato con 3.14).

```bash
python -m venv .venv
.venv\Scripts\activate            # Windows  (Linux/macOS: source .venv/bin/activate)
pip install -e ".[dev]"
nbstripout --install              # gli output dei notebook non entrano mai nei commit

python -m vo2max.ingest_physionet # scarica e verifica i dati da PhysioNet (Malaga e ACTES)
dagster dev                       # interfaccia su http://localhost:3000
```

Da Dagster si lancia il job `giornata_di_laboratorio`: ogni esecuzione consegna i prossimi test e aggiorna tutto
fino alla dashboard. Senza Dagster, gli stessi passi a mano:

```bash
python -m vo2max.lab_simulator --n 100
python -m vo2max.load_bronze
python -m vo2max.load_actes
dbt build --project-dir dbt --profiles-dir dbt
python -m vo2max.export_dashboard
```

Parametri (variabili d'ambiente): `VO2_LAB_TESTS_PER_DAY` (test per giorno, default 25), `VO2_LAB_SCHEDULE_CRON`
(cadenza del "giorno", default ogni mattina; per una demo `* * * * *` = ogni minuto), `VO2_DATA_DIR`, `VO2_WAREHOUSE`.

**Con Docker:**

```bash
docker build -t vo2max-pipeline .
docker run -p 3000:3000 -v vo2max-data:/data vo2max-pipeline
```

**Test:** `pytest` · `ruff check src tests` · la CI su GitHub Actions esegue lint, `dbt parse`, la suite e la build
dell'immagine Docker a ogni push.

## Il metodo della stima

1. **Ossigeno dalla velocità** (equazione di corsa ACSM): VO2 = 0,2 × v [m/min] + 0,9 × v × pendenza + 3,5.
2. **Solo la parte facile del test:** corsa (≥ 8 km/h) e FC ≤ 85% della FC massima stimata.
3. **Retta battiti → ossigeno** su quei punti, estesa alla **FC massima stimata dall'età** (Tanaka: 208 − 0,7 × età).

Un test non è stimabile se ha meno di 20 punti utili o un'escursione di FC sotto i 15 bpm: è lo stesso limite che
ha un orologio con pochi dati.

## Limiti dichiarati

- **Pendenza sconosciuta.** Non è nei dati, né nella documentazione, né nell'articolo del laboratorio. Ipotesi
  principale 0%; con 1% l'errore medio passa da +7,0 a +9,3 mL/kg/min.
- **Protocollo a rampa.** Su tapis roulant la velocità sale di 1 km/h al minuto: FC e ossigeno sono sempre un po'
  in ritardo. Una corsa all'aperto è diversa.
- **Non è l'algoritmo di un marchio.** È il principio pubblicato su cui questi algoritmi si basano.
- **Il dataset non indica lo sport** praticato da ciascun atleta: il confronto con gli sport è di livello, non
  di disciplina. I valori di riferimento vengono da studi con ergometri diversi (tapis roulant o cicloergometro) e
  per la corsa femminile non è stato trovato un valore verificabile.
- **ACTES non ha il sesso atleta per atleta** e ha una riga per battito: lì valgono solo i metodi basati sul tempo
  (media di 30 secondi) e non la stima tipo smartwatch, che richiede la velocità di corsa.
- **Flusso simulato.** I test arrivano "giorno per giorno" per mettere alla prova la pipeline incrementale; i dati
  sono quelli reali del laboratorio.

## Dati e licenza

Fonte: Mongin D., García Romero J., Alvero Cruz J. R. (2021). *Treadmill Maximal Exercise Tests from the Exercise
Physiology and Human Performance Lab of the University of Malaga* (version 1.0.1). PhysioNet.
https://doi.org/10.13026/7ezk-j442

Articolo: Mongin D. et al. (2021). *Heart rate recovery to assess fitness: comparison of different calculation
methods in a large cross-sectional study*. Research in Sports Medicine. https://doi.org/10.1080/15438627.2021.1954513

Piattaforma (citazione richiesta da PhysioNet): Pollard T. et al. (2026). *PhysioNet as a global platform for
biomedical research*. Nature Health. https://doi.org/10.1038/s44360-026-00096-z

Seconda fonte: Chabert C., Mongin D., Hermand E., Collado A., Hue O. (2022). *Cardiorespiratory measurement from
graded cycloergometer exercise testing* (version 1.0.0). PhysioNet. https://doi.org/10.13026/2qs3-kh43

I dati di Malaga sono distribuiti con la *PhysioNet Contributor Review Health Data License 1.5.0*, quelli di ACTES
con la *Open Data Commons Attribution License 1.0*. **Non sono inclusi in questo repository**: la pipeline li scarica dalla fonte ufficiale e ne verifica l'integrità. La dashboard contiene
solo valori aggregati o derivati, senza identificativi.

## Struttura

```
src/vo2max/        ingestione, laboratorio simulato, bronze, Zenodo, export, definizioni Dagster
dbt/               modelli silver e gold, test di qualità
tests/             pytest su dati sintetici (pipeline completa)
notebooks/         esplorazione iniziale dei dati
dashboard/         modello HTML, dati aggregati, dashboard generata
```

## Prossimi passi

- Terza fonte nello schema comune: giovani calciatori su cicloergometro (Zenodo, CC BY 4.0, file Excel).
- Sesso atleta per atleta per ACTES (la documentazione riporta solo il totale: 10 maschi, 8 femmine).
- Valore di riferimento per la corsa femminile d'élite.
