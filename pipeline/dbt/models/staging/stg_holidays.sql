-- Országos munkaszüneti napok (a Nager.Date regionális ünnepeit kihagyjuk).
select date::date as holiday_date, min(name) as holiday_name, min(local_name) as holiday_local_name
from {{ source('raw', 'holidays') }}
where is_national
group by 1
