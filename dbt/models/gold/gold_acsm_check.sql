-- Diagnosi del primo passaggio della stima: l'equazione ACSM (ossigeno dalla velocità)
-- confrontata con l'ossigeno MISURATO alla stessa velocità, nella stessa zona "facile"
-- usata dalla stima. Se ACSM sovrastima già qui, l'errore si propaga all'estrapolazione.

with pts as (
    select
        round(m.speed_kmh)                          as speed_kmh,
        m.vo2_ml_min / sub.weight_kg                as vo2_measured,
        0.2 * m.speed_m_min + 3.5                   as vo2_acsm
    from {{ ref('silver_measure') }} m
    join {{ ref('silver_test_summary') }} s using (test_id)
    join {{ ref('silver_subject') }} sub using (test_id)
    join {{ ref('gold_vo2max_estimated') }} e using (test_id)
    where e.vo2max_est is not null
      and m.t_s <= s.t_end_exercise
      and m.vo2_ml_min is not null
      and m.hr_bpm is not null
      and m.speed_kmh >= {{ var('min_running_speed_kmh') }}
      and m.hr_bpm <= {{ var('submax_hr_fraction') }} * e.hrmax_tanaka
)

select
    speed_kmh,
    count(*)                                        as n_breaths,
    round(avg(vo2_acsm), 1)                         as vo2_acsm,
    round(avg(vo2_measured), 1)                     as vo2_measured,
    round(avg(vo2_acsm - vo2_measured), 1)          as acsm_minus_measured
from pts
group by speed_kmh
having count(*) >= 100        -- velocità con pochi respiri: medie poco affidabili
order by speed_kmh
