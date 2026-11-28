-- Dove si collocano gli atleti di Malaga rispetto agli sport? Per ogni riferimento (stesso sesso):
-- quota dei nostri test con VO2 max misurato dentro, sotto o sopra la fascia dello sport.
-- Il dataset di Malaga non indica lo sport praticato: è un confronto di livello, non di disciplina.

with ref as (
    select * from {{ ref('sport_reference') }}
),

lab as (
    select sex, vo2max_lab from {{ ref('gold_vo2max_measured') }} where source = 'malaga'
)

select
    ref.sport,
    ref.sesso,
    ref.livello,
    ref.n_atleti,
    ref.vo2max_basso,
    ref.vo2max_alto,
    ref.tipo_valore,
    ref.ergometro,
    ref.fonte,
    ref.doi,
    ref.pmid,
    count(lab.vo2max_lab)                                                            as n_malaga,
    round(100.0 * avg(case when lab.vo2max_lab < ref.vo2max_basso then 1 else 0 end), 1) as pct_sotto,
    round(100.0 * avg(case when lab.vo2max_lab between ref.vo2max_basso and ref.vo2max_alto
                           then 1 else 0 end), 1)                                    as pct_dentro,
    round(100.0 * avg(case when lab.vo2max_lab > ref.vo2max_alto then 1 else 0 end), 1)  as pct_sopra
from ref
left join lab on lab.sex = ref.sesso
group by all
order by ref.sesso desc, ref.vo2max_alto desc
