-- Una riga per test: dati dell'atleta con nomi, unità e codifiche armonizzati.
-- SCHEMA COMUNE per tutte le fonti: ogni fonte ha il suo adattatore (una CTE) che porta le
-- proprie colonne a questo schema; le colonne che una fonte non ha restano NULL, dichiarate.

with malaga_ranked as (
    select
        *,
        -- se un test venisse caricato due volte, teniamo la versione più recente
        row_number() over (partition by ID_test order by _ingested_at desc) as rn
    from {{ source('bronze', 'malaga_subject') }}
),

malaga as (
    select
        'malaga'                                        as source,
        'treadmill'                                     as ergometer,
        ID_test                                         as test_id,
        'malaga_' || ID                                 as athlete_id,
        cast(split_part(ID_test, '_', 2) as integer)    as test_number,
        Age                                             as age_years,
        case Sex when 1 then 'F' when 0 then 'M' end    as sex,   -- 1 = donna (doc. PhysioNet)
        cast(null as varchar)                           as sport, -- non indicato dalla fonte
        Weight                                          as weight_kg,
        Height                                          as height_cm,
        Temperature                                     as temperature_c,
        Humidity                                        as humidity_pct,
        _ingested_at
    from malaga_ranked
    where rn = 1
),

actes as (
    select
        'actes'                                         as source,
        'cycle_ergometer'                               as ergometer,
        'actes_' || ID                                  as test_id,
        'actes_' || ID                                  as athlete_id,
        1                                               as test_number,
        cast(age as double)                             as age_years,
        cast(null as varchar)                           as sex,   -- solo aggregato nella doc (10 M, 8 F)
        case sport
            when 'fencing' then 'scherma'
            when 'kayak' then 'kayak'
            when 'triathlon' then 'triathlon'
            else sport
        end                                             as sport,
        Weight                                          as weight_kg,
        cast(Height as double)                          as height_cm,
        cast(null as double)                            as temperature_c,
        cast(null as double)                            as humidity_pct,
        _ingested_at
    from {{ source('bronze', 'actes_subject') }}
)

select *, round(weight_kg / power(height_cm / 100, 2), 1) as bmi
from (
    select * from malaga
    union all
    select * from actes
)
