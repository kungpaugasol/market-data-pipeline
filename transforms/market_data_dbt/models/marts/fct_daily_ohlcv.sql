{{ config(
    materialized='incremental',
    unique_key=['symbol_key', 'date_key'],
    incremental_strategy='merge',
    on_schema_change='sync_all_columns',
) }}

{%- set lookback_days = var('incremental_lookback_days', 7) | int -%}

with stg as (
    select * from {{ ref('stg_daily_ohlcv') }}

    {% if is_incremental() %}
    where trade_date >= (
        select coalesce(max(trade_date), date '1900-01-01')
            - interval {{ lookback_days }} day
        from {{ this }}
    )
    {% endif %}
),

dim_symbol as (
    select * from {{ ref('dim_symbol') }}
),

dim_date as (
    select * from {{ ref('dim_date') }}
),

joined as (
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
        stg.ingestion_ts,
        stg.run_id,
        {% if is_incremental() %}
        coalesce(
            lag(stg.close) over (
                partition by stg.symbol
                order by stg.trade_date
            ),
            (
                select prior.close
                from {{ this }} as prior
                where prior.symbol = stg.symbol
                  and prior.trade_date < stg.trade_date
                order by prior.trade_date desc
                limit 1
            )
        ) as prior_close
        {% else %}
        lag(stg.close) over (
            partition by stg.symbol
            order by stg.trade_date
        ) as prior_close
        {% endif %}
    from stg
    inner join dim_symbol
        on stg.symbol = dim_symbol.symbol
    inner join dim_date
        on stg.trade_date = dim_date.date_day
)

select
    symbol_key,
    date_key,
    symbol,
    trade_date,
    open,
    high,
    low,
    close,
    adj_close,
    volume,
    volume * close as dollar_volume,
    close / nullif(prior_close, 0) - 1 as daily_return,
    ingestion_ts,
    run_id
from joined
