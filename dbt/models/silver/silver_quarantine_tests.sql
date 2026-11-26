-- Test messi da parte per problemi di qualità, con il motivo.
-- Non bloccano la pipeline: i modelli gold usano solo i test che NON sono qui.
-- (I file illeggibili sono già fermati prima, in data/quarantine, da vo2max.load_bronze.)

with s as (
    select * from {{ ref('silver_test_summary') }}
),

sub as (
    select * from {{ ref('silver_subject') }}
),

checked as (
    select
        coalesce(s.test_id, sub.test_id) as test_id,
        case
            when sub.test_id is null                         then 'missing_subject'
            when s.test_id is null                           then 'missing_measures'
            when s.n_vo2 = 0                                 then 'no_vo2'
            when s.hr_clean_share < 0.5                      then 'hr_mostly_missing'
            when s.exercise_s < {{ var('min_exercise_seconds') }} then 'exercise_too_short'
            when sub.weight_kg is null or sub.age_years is null   then 'missing_weight_or_age'
        end as reason
    from s
    full outer join sub using (test_id)
)

select test_id, reason
from checked
where reason is not null
