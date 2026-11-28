-- Ogni riga di riferimento deve avere una fonte rintracciabile (DOI o PMID), una fascia ordinata
-- e, quando c'è media ± DS, una fascia uguale a media ± 1 DS.
select *
from {{ ref('sport_reference') }}
where (doi is null and pmid is null)
   or vo2max_basso > vo2max_alto
   or (vo2max_media is not null and (
        abs(vo2max_basso - (vo2max_media - vo2max_ds)) > 0.05
        or abs(vo2max_alto - (vo2max_media + vo2max_ds)) > 0.05))
