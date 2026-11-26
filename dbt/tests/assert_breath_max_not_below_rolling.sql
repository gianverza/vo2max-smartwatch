-- Coerenza matematica: il respiro singolo più alto non può essere minore di una media
-- (la media di valori non supera mai il loro massimo). Se fallisce, c'è un bug nel calcolo.
select test_id, vo2max_breath_max, vo2max_seconds_30, vo2max_breaths_15
from {{ ref('gold_vo2max_measured') }}
where vo2max_breath_max + 0.01 < vo2max_seconds_30
   or vo2max_breath_max + 0.01 < vo2max_breaths_15
