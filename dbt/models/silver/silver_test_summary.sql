-- Una riga per test: fasi del protocollo e indicatori di qualità.
--
-- Intensità = velocità (tapis roulant) oppure potenza (cicloergometro).
-- Fine dello sforzo = ultimo istante all'intensità massima. Dopo inizia il recupero, che va
-- escluso: lì la FC scende lentamente mentre l'intensità è già bassa.

with m as (
    select *, coalesce(speed_kmh, power_w) as intensity
    from {{ ref('silver_measure') }}
),

peak as (
    select test_id, max(intensity) as peak_intensity
    from m
    group by test_id
),

exercise_end as (
    select m.test_id, max(m.t_s) as t_end_exercise
    from m
    join peak using (test_id)
    where m.intensity = peak.peak_intensity
    group by m.test_id
),

first_moving as (
    select test_id, min(t_s) as t_first_moving
    from m
    where intensity > 0
    group by test_id
)

select
    m.test_id,
    any_value(m.source)                                     as source,
    count(*)                                                as n_samples,
    count(m.vo2_raw)                                        as n_vo2,
    count(m.hr_bpm)                                         as n_hr_clean,
    round(count(m.hr_bpm) / count(*), 3)                    as hr_clean_share,
    count(*) filter (where m.hr_cleaned)                    as n_hr_removed,
    max(m.speed_kmh)                                        as peak_speed_kmh,
    max(m.power_w)                                          as peak_power_w,
    any_value(fm.t_first_moving)                            as t_first_moving,
    any_value(ee.t_end_exercise)                            as t_end_exercise,
    any_value(ee.t_end_exercise) - any_value(fm.t_first_moving) as exercise_s,
    max(m.t_s)                                              as t_last,
    max(m.t_s) - any_value(ee.t_end_exercise)               as recovery_s
from m
join peak using (test_id)
left join exercise_end ee using (test_id)
left join first_moving fm using (test_id)
group by m.test_id
