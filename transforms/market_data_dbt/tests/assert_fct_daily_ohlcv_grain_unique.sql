select
    symbol_key,
    date_key,
    count(*) as n
from {{ ref('fct_daily_ohlcv') }}
group by symbol_key, date_key
having count(*) > 1
