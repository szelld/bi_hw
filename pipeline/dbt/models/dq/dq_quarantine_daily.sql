-- Karanténba került sorok naponta (a visszajátszás napja szerint) és okonként.
select
    coalesce(_replay_day, {{ replay_day() }})   as replay_day,
    source_table,
    invalid_reason,
    count(*)                                    as rows
from {{ ref('quarantine_rows') }}
group by 1, 2, 3
