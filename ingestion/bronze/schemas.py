try:
    import pandera.pandas as pa
except ImportError:
    import pandera as pa

daily_ohlcv_schema = pa.DataFrameSchema(
    {
        "Date": pa.Column(pa.DateTime),
        "Open": pa.Column(float),
        "High": pa.Column(float),
        "Low": pa.Column(float),
        "Close": pa.Column(float),
        "Adj Close": pa.Column(float),
        "Volume": pa.Column(int),
        "symbol": pa.Column(str),
        "source": pa.Column(str),
        "run_id": pa.Column(str),
        "ingestion_ts": pa.Column(pa.DateTime),
    },
    coerce=True,
    strict=False,
    ordered=False,
)
