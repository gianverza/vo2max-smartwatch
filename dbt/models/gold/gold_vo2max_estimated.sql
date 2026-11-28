-- Stima del VO2 max "tipo smartwatch": senza analizzatore di gas, solo FC + velocità.
-- Ricostruiamo il METODO con formule pubblicate, non l'algoritmo proprietario di un marchio.
--
-- 1. Ossigeno dalla velocità (equazione di corsa ACSM):
--      VO2 [mL/kg/min] = 0,2 * v [m/min] + 0,9 * v * pendenza + 3,5
--    La pendenza del tapis roulant NON è nota (né nei dati né negli articoli): usiamo 0% come
--    ipotesi principale e 1% come analisi di sensibilità.
-- 2. Solo la parte "facile" del test, come vedrebbe un orologio in un allenamento normale:
--    corsa (velocità >= 8 km/h, sotto si cammina e l'equazione non vale) e FC <= 85% della
--    FC massima stimata dall'età.
-- 3. Retta FC -> VO2 su quei punti (regressione lineare), estesa fino alla FC massima stimata:
--      Tanaka: 208 - 0,7 * età  (principale)      Fox: 220 - età  (confronto)
--
-- Limite da dichiarare: il protocollo è una rampa continua, quindi FC e VO2 sono sempre un po'
-- "in ritardo" rispetto alla velocità; un orologio ha lo stesso problema nelle corse vere.

with valid as (
    select test_id from {{ ref('silver_test_summary') }}
    where test_id not in (select test_id from {{ ref('silver_quarantine_tests') }})
),

athletes as (
    select
        sub.test_id,
        sub.age_years,
        208 - 0.7 * sub.age_years      as hrmax_tanaka,
        220 - sub.age_years            as hrmax_fox
    from {{ ref('silver_subject') }} sub
    join valid using (test_id)
    -- la stima tipo smartwatch usa la velocità di corsa: solo test su tapis roulant
    where sub.ergometer = 'treadmill'
),

points as (
    select
        m.test_id,
        m.hr_bpm,
        0.2 * m.speed_m_min + 3.5                                   as vo2_acsm_grade0,
        0.2 * m.speed_m_min + 0.9 * m.speed_m_min * 0.01 + 3.5      as vo2_acsm_grade1
    from {{ ref('silver_measure') }} m
    join {{ ref('silver_test_summary') }} s using (test_id)
    join athletes a using (test_id)
    where m.t_s <= s.t_end_exercise
      and m.hr_bpm is not null
      and m.speed_kmh >= {{ var('min_running_speed_kmh') }}
      and m.hr_bpm <= {{ var('submax_hr_fraction') }} * a.hrmax_tanaka
),

fit as (
    select
        test_id,
        count(*)                                    as n_points,
        max(hr_bpm) - min(hr_bpm)                   as hr_span_bpm,
        regr_slope(vo2_acsm_grade0, hr_bpm)         as slope_g0,
        regr_intercept(vo2_acsm_grade0, hr_bpm)     as intercept_g0,
        regr_slope(vo2_acsm_grade1, hr_bpm)         as slope_g1,
        regr_intercept(vo2_acsm_grade1, hr_bpm)     as intercept_g1,
        regr_r2(vo2_acsm_grade0, hr_bpm)            as r2
    from points
    group by test_id
),

judged as (
    select
        a.*,
        f.n_points,
        f.hr_span_bpm,
        f.slope_g0, f.intercept_g0, f.slope_g1, f.intercept_g1, f.r2,
        case
            when f.test_id is null                                 then 'no_submax_running_points'
            when f.n_points < {{ var('min_points') }}              then 'too_few_points'
            when f.hr_span_bpm < {{ var('min_hr_span_bpm') }}      then 'hr_range_too_narrow'
            when f.slope_g0 <= 0                                   then 'non_positive_slope'
        end as not_estimable_reason
    from athletes a
    left join fit f using (test_id)
)

select
    test_id,
    age_years,
    round(hrmax_tanaka, 1)                                         as hrmax_tanaka,
    hrmax_fox,
    coalesce(n_points, 0)                                          as n_points,
    hr_span_bpm,
    round(r2, 3)                                                   as r2,
    not_estimable_reason,
    case when not_estimable_reason is null
        then round(intercept_g0 + slope_g0 * hrmax_tanaka, 2) end  as vo2max_est,          -- principale
    case when not_estimable_reason is null
        then round(intercept_g1 + slope_g1 * hrmax_tanaka, 2) end  as vo2max_est_grade1,
    case when not_estimable_reason is null
        then round(intercept_g0 + slope_g0 * hrmax_fox, 2) end     as vo2max_est_fox
from judged
