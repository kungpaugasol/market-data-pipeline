with stg as (
    select * from {{ ref('stg_daily_ohlcv') }}
),

dim_symbol as (
    select * from {{ ref('dim_symbol') }}
),

dim_date as (
    select * from {{ ref('dim_date') }}
)

select
    dim_symbol.symbol_key,
    dim_date.date_key,
    stg.symbol,
    stg.trade_date,
    stg.open,
    stg.high,
    stg.low,
    stg.close,
    stg.adj_close,
    stg.volume,
    stg.volume * stg.close as dollar_volume,
    stg.close / nullif(lag(stg.close) over (
        partition by stg.symbol
        order by stg.trade_date
    ), 0) - 1 as daily_return,
    stg.ingestion_ts,
    stg.run_id
from stg
inner join dim_symbol
    on stg.symbol = dim_symbol.symbol
inner join dim_date
    on stg.trade_date = dim_date.date_day
