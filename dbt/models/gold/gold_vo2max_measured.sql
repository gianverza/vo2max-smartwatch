-- VO2 max "di laboratorio" per test, calcolato con 4 metodi diversi sugli stessi respiri.
-- Scoperta secondaria del progetto: anche il valore di laboratorio dipende da come lo calcoli.
--
-- Si usano solo i respiri fino alla fine dello sforzo (niente recupero).
--   breath_max : il singolo respiro più alto (sensibile al rumore: tende a sovrastimare)
--   breaths_15 : massima media mobile di 15 respiri consecutivi
--   seconds_30 : massima media mobile su 30 secondi  -> RIFERIMENTO del progetto (prassi comune)
--   last_10    : media degli ultimi 10 respiri dello sforzo (metodo di Mongin et al. 2021)
-- Tutti in mL/kg/min (VO2 assoluto in mL/min diviso il peso).
-- ACTES ha una riga per BATTITO, non per respiro: i metodi "a respiri" (15 respiri, ultimi 10)
-- lì non hanno senso e restano NULL; la media su 30 secondi, basata sul tempo, vale per entrambe.

with valid as (
    select test_id from {{ ref('silver_test_summary') }}
    where test_id not in (select test_id from {{ ref('silver_quarantine_tests') }})
),

effort as (
    select m.source, m.test_id, m.sample_idx, m.t_s, m.vo2_ml_min, m.hr_bpm
    from {{ ref('silver_measure') }} m
    join {{ ref('silver_test_summary') }} s using (test_id)
    join valid using (test_id)
    where m.t_s <= s.t_end_exercise
      and m.vo2_ml_min is not null
),

rolling as (
    select
        *,
        avg(vo2_ml_min) over w15                                 as avg_15,
        count(*) over w15                                        as n_15,
        avg(vo2_ml_min) over w30                                 as avg_30,
        t_s - min(t_s) over w30                                  as span_30,
        row_number() over (partition by test_id order by t_s desc, sample_idx desc) as rev_idx
    from effort
    window
        w15 as (partition by test_id order by sample_idx rows between 14 preceding and current row),
        w30 as (partition by test_id order by t_s range between 29 preceding and current row)
),

per_test as (
    select
        test_id,
        any_value(source)                                        as source,
        max(vo2_ml_min)                                          as breath_max_ml_min,
        max(avg_15) filter (where n_15 = 15 and source = 'malaga') as breaths_15_ml_min,
        -- finestre "piene": almeno 20 s di respiri, per non premiare l'inizio del test
        max(avg_30) filter (where span_30 >= 20)                 as seconds_30_ml_min,
        avg(vo2_ml_min) filter (where rev_idx <= 10 and source = 'malaga') as last_10_ml_min,
        max(hr_bpm)                                              as hr_peak_bpm
    from rolling
    group by test_id
)

select
    p.test_id,
    sub.source,
    sub.ergometer,
    sub.sport,
    sub.sex,
    sub.age_years,
    sub.weight_kg,
    s.peak_speed_kmh,
    s.peak_power_w,
    p.hr_peak_bpm,
    round(p.breath_max_ml_min / sub.weight_kg, 2)                as vo2max_breath_max,
    round(p.breaths_15_ml_min / sub.weight_kg, 2)                as vo2max_breaths_15,
    round(p.seconds_30_ml_min / sub.weight_kg, 2)                as vo2max_seconds_30,
    round(p.last_10_ml_min / sub.weight_kg, 2)                   as vo2max_last_10,
    round(p.seconds_30_ml_min / sub.weight_kg, 2)                as vo2max_lab,    -- riferimento
    -- livello di allenamento: terzili del VO2 max misurato, separati per fonte e sesso
    -- (solo dove il sesso è noto: su ACTES non è indicato atleta per atleta)
    case when sub.sex is not null then
        case ntile(3) over (partition by sub.source, sub.sex order by p.seconds_30_ml_min / sub.weight_kg)
            when 1 then 'basso' when 2 then 'medio' else 'alto'
        end
    end                                                          as fitness_level
from per_test p
join {{ ref('silver_subject') }} sub using (test_id)
join {{ ref('silver_test_summary') }} s using (test_id)
where p.seconds_30_ml_min is not null
