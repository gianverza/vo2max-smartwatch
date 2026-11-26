-- Un respiro per riga, con nomi/unità armonizzati e segnale ripulito.
--
-- INCREMENTALE: a ogni esecuzione elabora solo le righe bronze arrivate dopo l'ultima già
-- trasformata (_ingested_at). I test arrivano sempre interi, quindi le finestre "per test"
-- qui sotto vedono sempre il test completo.
--
-- Pulizia (i valori originali restano nelle colonne *_raw):
-- 1. plausibilità fisiologica: FC fuori 30-230 bpm e VO2 fuori 100-8000 mL/min -> NULL
--    (es. HR = 0, VO2 negativo trovati in esplorazione);
-- 2. artefatti di FC: un battito che si discosta più del 20% dalla mediana dei 15 respiri
--    attorno è un errore del sensore (es. 177 -> 109 -> 177). Soglia del 20% come in
--    Mongin et al. 2021; il confronto con la mediana locale invece che col punto precedente
--    evita di "accettare" una serie di valori sbagliati consecutivi.

{{ config(
    materialized='incremental',
    unique_key=['test_id', 'sample_idx'],
    incremental_strategy='delete+insert'
) }}

with src as (
    select *
    from {{ source('bronze', 'malaga_measure') }}
    {% if is_incremental() %}
    where _ingested_at > (select coalesce(max(_ingested_at), '1900-01-01'::timestamptz) from {{ this }})
    {% endif %}
),

plausible as (
    select
        ID_test                                             as test_id,
        _row_number                                         as sample_idx,
        "time"                                              as t_s,
        Speed                                               as speed_kmh,
        HR                                                  as hr_raw,
        VO2                                                 as vo2_raw,
        VCO2                                                as vco2_ml_min,
        RR                                                  as rr_per_min,
        VE                                                  as ve_l_min,
        case when HR between 30 and 230 then HR end         as hr_plausible,
        case when VO2 between 100 and 8000 then VO2 end     as vo2_plausible,
        _ingested_at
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
    test_id,
    sample_idx,
    t_s,
    speed_kmh,
    speed_kmh * 1000.0 / 60                                  as speed_m_min,
    case
        when abs(hr_plausible - hr_local_median) / hr_local_median > 0.20 then null
        else hr_plausible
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
