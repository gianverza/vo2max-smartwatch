-- Un campione per riga (un respiro per Malaga, un battito per ACTES), schema comune e segnale ripulito.
--
-- INCREMENTALE: a ogni esecuzione elabora solo le righe bronze arrivate dopo l'ultima già
-- trasformata (_ingested_at, separatamente per ogni fonte). I test arrivano sempre interi,
-- quindi le finestre "per test" qui sotto vedono sempre il test completo.
--
-- Adattatori per fonte (unità armonizzate):
--   Malaga: velocità km/h, FC in bpm, VO2 in mL/min
--   ACTES:  potenza in W, FC ricavata dall'intervallo tra battiti (60000 / RR in ms),
--           VO2 da L/min a mL/min; il tempo è negativo durante il riposo iniziale
--
-- Pulizia (i valori originali restano nelle colonne *_raw):
-- 1. plausibilità fisiologica: FC fuori 30-230 bpm e VO2 fuori 100-8000 mL/min -> NULL
-- 2. artefatti di FC: un valore che si discosta più del 20% dalla mediana dei 15 campioni
--    attorno è un errore del sensore. Soglia del 20% come in Mongin et al. 2021; il confronto
--    con la mediana locale invece che col punto precedente evita di "accettare" una serie di
--    valori sbagliati consecutivi.

{{ config(
    materialized='incremental',
    unique_key=['test_id', 'sample_idx'],
    incremental_strategy='delete+insert'
) }}

with malaga as (
    select
        'malaga'                            as source,
        ID_test                             as test_id,
        _row_number                         as sample_idx,
        cast("time" as double)              as t_s,
        Speed                               as speed_kmh,
        cast(null as double)                as power_w,
        cast(HR as double)                  as hr_raw,
        cast(VO2 as double)                 as vo2_raw,
        cast(VCO2 as double)                as vco2_ml_min,
        cast(RR as double)                  as rr_per_min,
        VE                                  as ve_l_min,
        _ingested_at
    from {{ source('bronze', 'malaga_measure') }}
    {% if is_incremental() %}
    where _ingested_at > (select coalesce(max(_ingested_at), '1900-01-01'::timestamptz)
                          from {{ this }} where source = 'malaga')
    {% endif %}
),

actes as (
    select
        'actes'                             as source,
        'actes_' || ID                      as test_id,
        _row_number                         as sample_idx,
        "time"                              as t_s,
        cast(null as double)                as speed_kmh,
        cast(power as double)               as power_w,
        60000.0 / nullif(RR, 0)             as hr_raw,     -- RR = ms tra due battiti
        VO2 * 1000                          as vo2_raw,    -- L/min -> mL/min
        cast(null as double)                as vco2_ml_min,
        cast(null as double)                as rr_per_min,
        cast(null as double)                as ve_l_min,
        _ingested_at
    from {{ source('bronze', 'actes_measure') }}
    {% if is_incremental() %}
    where _ingested_at > (select coalesce(max(_ingested_at), '1900-01-01'::timestamptz)
                          from {{ this }} where source = 'actes')
    {% endif %}
),

src as (
    select * from malaga
    union all
    select * from actes
),

plausible as (
    select
        *,
        case when hr_raw between 30 and 230 then hr_raw end         as hr_plausible,
        case when vo2_raw between 100 and 8000 then vo2_raw end     as vo2_plausible
    from src
),

with_median as (
    select
        *,
        median(hr_plausible) over (
            partition by test_id order by sample_idx
            rows between 7 preceding and 7 following
        ) as hr_local_median
    from plausible
)

select
    source,
    test_id,
    sample_idx,
    t_s,
    speed_kmh,
    speed_kmh * 1000.0 / 60                                  as speed_m_min,
    power_w,
    case
        when abs(hr_plausible - hr_local_median) / hr_local_median > 0.20 then null
        else round(hr_plausible, 1)
    end                                                      as hr_bpm,
    vo2_plausible                                            as vo2_ml_min,
    vco2_ml_min,
    rr_per_min,
    ve_l_min,
    hr_raw,
    vo2_raw,
    (hr_raw is not null and (
        hr_plausible is null
        or abs(hr_plausible - hr_local_median) / hr_local_median > 0.20
    ))                                                       as hr_cleaned,
    _ingested_at
from with_median
