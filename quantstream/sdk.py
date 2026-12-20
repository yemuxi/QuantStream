"""Synchronous QuantStream SDK. Each call returns one page as a Polars frame."""
from io import BytesIO

import httpx
import polars as pl


class QuantClient:
    def __init__(self, base_url="http://127.0.0.1:8000", *, timeout=30, transport=None):
        self.http = httpx.Client(base_url=base_url, timeout=timeout, transport=transport)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        self.http.close()

    def _get(self, path, **params):
        response = self.http.get("/api/v1/" + path,
                                 params={k: v for k, v in params.items() if v is not None})
        response.raise_for_status()
        if params.get("format") == "parquet":
            return pl.read_parquet(BytesIO(response.content))
        rows = response.json()
        return pl.DataFrame([rows] if isinstance(rows, dict) else rows, infer_schema_length=None)

    def bars(self, symbol="BTCUSDT", **params):
        return self._get("bars", symbol=symbol, format="parquet", **params)

    def factors(self, symbol="BTCUSDT", **params):
        return self._get("factors", symbol=symbol, format="parquet", **params)

    def latest_bar(self, symbol="BTCUSDT", **params):
        return self._get("bars/latest", symbol=symbol, format="parquet", **params)

    def latest_factors(self, symbol="BTCUSDT", **params):
        return self._get("factors/latest", symbol=symbol, format="parquet", **params)

    def trades(self, symbol="BTCUSDT", **params):
        return self._get("trades", symbol=symbol, format="parquet", **params)

    def symbols(self):
        return self._get("symbols")

    def quality(self):
        return self._get("quality")

    def factor_metadata(self):
        return self._get("factors/metadata")
