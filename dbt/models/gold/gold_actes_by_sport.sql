-- Seconda fonte (ACTES): VO2 max misurato su cicloergometro in atleti adolescenti, per sport.
-- Qui lo sport è noto atleta per atleta (a differenza di Malaga). Campioni molto piccoli:
-- si riportano mediana, minimo e massimo, non medie con decimali che suggerirebbero precisione.

select
    sport,
    count(*)                                    as n_atleti,
    round(min(age_years), 0)                    as eta_min,
    round(max(age_years), 0)                    as eta_max,
    round(median(vo2max_lab), 1)                as vo2max_mediana,
    round(min(vo2max_lab), 1)                   as vo2max_min,
    round(max(vo2max_lab), 1)                   as vo2max_max,
    round(median(peak_power_w), 0)              as potenza_max_mediana_w,
    round(median(hr_peak_bpm), 0)               as fc_max_mediana
from {{ ref('gold_vo2max_measured') }}
where source = 'actes'
group by sport
order by vo2max_mediana desc
