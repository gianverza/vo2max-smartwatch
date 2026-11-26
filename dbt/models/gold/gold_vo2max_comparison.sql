-- Domanda del progetto: quanto sbaglia la stima tipo smartwatch rispetto al laboratorio,
-- e per chi sbaglia di più? Una riga per test stimabile.
-- errore > 0: la stima è più alta del valore misurato (sovrastima).

select
    m.test_id,
    m.sex,
    m.age_years,
    case
        when m.age_years < 20 then '<20'
        when m.age_years < 30 then '20-29'
        when m.age_years < 40 then '30-39'
        else '40+'
    end                                                     as age_group,
    m.fitness_level,
    m.vo2max_lab,
    e.vo2max_est,
    e.vo2max_est_grade1,
    e.vo2max_est_fox,
    round(e.vo2max_est - m.vo2max_lab, 2)                   as error,
    round(abs(e.vo2max_est - m.vo2max_lab), 2)              as abs_error,
    round(100 * (e.vo2max_est - m.vo2max_lab) / m.vo2max_lab, 1) as pct_error,
    round(e.vo2max_est_grade1 - m.vo2max_lab, 2)            as error_grade1,
    round(e.vo2max_est_fox - m.vo2max_lab, 2)               as error_fox,
    e.hrmax_tanaka,
    m.hr_peak_bpm,
    round(e.hrmax_tanaka - m.hr_peak_bpm, 1)                as hrmax_pred_minus_real,
    e.n_points,
    e.r2
from {{ ref('gold_vo2max_measured') }} m
join {{ ref('gold_vo2max_estimated') }} e using (test_id)
where e.vo2max_est is not null
