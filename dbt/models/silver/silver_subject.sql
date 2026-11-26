-- Una riga per test: dati dell'atleta con nomi, unità e codifiche armonizzati.
-- Schema comune pensato per più fonti (colonne source ed ergometer).

with ranked as (
    select
        *,
        -- se un test venisse caricato due volte, teniamo la versione più recente
        row_number() over (partition by ID_test order by _ingested_at desc) as rn
    from {{ source('bronze', 'malaga_subject') }}
)

select
    'malaga'                                        as source,
    'treadmill'                                     as ergometer,
    ID_test                                         as test_id,
    ID                                              as athlete_id,
    cast(split_part(ID_test, '_', 2) as integer)    as test_number,
    Age                                             as age_years,
    case Sex when 1 then 'F' when 0 then 'M' end    as sex,   -- 1 = donna (doc. PhysioNet)
    Weight                                          as weight_kg,
    Height                                          as height_cm,
    round(Weight / power(Height / 100, 2), 1)       as bmi,
    Temperature                                     as temperature_c,
    Humidity                                        as humidity_pct,
    _ingested_at
from ranked
where rn = 1
