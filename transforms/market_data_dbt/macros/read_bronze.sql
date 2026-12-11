{% macro read_bronze() %}
{%- if var('raw_source', 'seed') == 'parquet' -%}
select
  symbol,
  "Date" as date,
  "Open" as open,
  "High" as high,
  "Low" as low,
  "Close" as close,
  "Adj Close" as adj_close,
  "Volume" as volume,
  source,
  run_id,
  ingestion_ts
from read_parquet('{{ var("bronze_glob", "../../data/bronze/daily_ohlcv/*/*/*.parquet") }}')
{%- else -%}
select * from {{ ref('raw_daily_ohlcv') }}
{%- endif -%}
{% endmacro %}
