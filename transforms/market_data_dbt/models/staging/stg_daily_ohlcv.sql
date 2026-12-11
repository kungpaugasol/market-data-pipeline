with source as (
    {{ read_bronze() }}
),

renamed as (
    select
        lower(cast(symbol as varchar)) as symbol,
        cast(date as date) as trade_date,
        cast(open as double) as open,
        cast(high as double) as high,
        cast(low as double) as low,
        cast(close as double) as close,
        cast(adj_close as double) as adj_close,
        cast(volume as bigint) as volume,
        cast(ingestion_ts as timestamp) as ingestion_ts,
        run_id
    from source
),

deduped as (
    select
        symbol,
        trade_date,
        open,
        high,
        low,
        close,
        adj_close,
        volume,
        ingestion_ts,
        run_id,
        row_number() over (
            partition by symbol, trade_date
            order by ingestion_ts desc
        ) as rn
    from renamed
)

select
    symbol,
    trade_date,
    open,
    high,
    low,
    close,
    adj_close,
    volume,
    ingestion_ts,
    run_id
from deduped
where rn = 1
