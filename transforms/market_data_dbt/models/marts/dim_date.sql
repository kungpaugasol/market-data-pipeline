with days as (
    {{ date_spine('2020-01-01', '2030-12-31') }}
)

select
    cast(strftime(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    extract(year from date_day)::int as year,
    extract(quarter from date_day)::int as quarter,
    extract(month from date_day)::int as month,
    extract(day from date_day)::int as day_of_month,
    dayname(date_day) as day_name,
    case when dayofweek(date_day) in (0, 6) then false else true end as is_weekday
from days
