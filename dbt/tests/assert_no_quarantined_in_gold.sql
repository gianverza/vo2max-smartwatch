-- I test in quarantena non devono mai arrivare nel gold.
select g.test_id
from {{ ref('gold_vo2max_measured') }} g
join {{ ref('silver_quarantine_tests') }} q using (test_id)
