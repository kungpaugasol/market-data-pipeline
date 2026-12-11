with src as (
    select * from {{ ref('symbols') }}
)

select
    row_number() over (order by symbol) as symbol_key,
    lower(cast(symbol as varchar)) as symbol,
    cast(name as varchar) as name,
    cast(sector as varchar) as sector,
    cast(exchange as varchar) as exchange,
    cast(active as boolean) as active
from src
