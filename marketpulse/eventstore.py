"""Raw events in S3, laid out so a single day/symbol can be replayed cheaply.

    s3://<bucket>/<prefix>/date=2026-12-04/symbol=NVDA/<first_ts>-<n>-<rand>.ndjson.gz

The first timestamp leads the object name, so a plain sorted listing replays in
order. Objects are gzipped newline-delimited JSON: boring, but Athena, DuckDB
and `zcat | jq` can all read it without any glue.
"""
from __future__ import annotations

import gzip
import heapq
import json
import time
import uuid
from collections import defaultdict
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime

from .events import Tick


def s3_client():
    import boto3

    from .config import settings
    return boto3.client("s3", endpoint_url=settings.s3_endpoint) if settings.s3_endpoint \
        else boto3.client("s3")


def day_of(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%d")


class EventStore:
    def __init__(self, client, bucket: str, prefix: str = "raw",
                 flush_every: int = 2000, flush_seconds: float = 30.0):
        self.s3 = client
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.flush_every = flush_every
        self.flush_seconds = flush_seconds
        self._buf: dict[tuple[str, str], list[Tick]] = defaultdict(list)
        self._count = 0
        self._last_flush = time.monotonic()
        self.objects_written = 0

    # writing ---------------------------------------------------------------
    def add(self, tick: Tick) -> None:
        self._buf[(day_of(tick.ts), tick.symbol)].append(tick)
        self._count += 1

    @property
    def buffered(self) -> int:
        return self._count

    def due(self) -> bool:
        return self._count >= self.flush_every or (
            self._count > 0 and time.monotonic() - self._last_flush >= self.flush_seconds)

    def flush(self) -> None:
        for (day, symbol), ticks in self._buf.items():
            if not ticks:
                continue
            ticks.sort(key=lambda t: t.ts)
            body = gzip.compress(b"\n".join(t.to_bytes() for t in ticks) + b"\n")
            key = (f"{self.prefix}/date={day}/symbol={symbol}/"
                   f"{ticks[0].ts:017.6f}-{len(ticks)}-{uuid.uuid4().hex[:8]}.ndjson.gz")
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=body,
                               ContentType="application/x-ndjson", ContentEncoding="gzip")
            self.objects_written += 1
        self._buf.clear()
        self._count = 0
        self._last_flush = time.monotonic()

    # reading ---------------------------------------------------------------
    def _keys(self, prefix: str) -> list[str]:
        keys, token = [], None
        while True:
            kw = {"Bucket": self.bucket, "Prefix": prefix}
            if token:
                kw["ContinuationToken"] = token
            page = self.s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in page.get("Contents", [])]
            if not page.get("IsTruncated"):
                return sorted(keys)
            token = page["NextContinuationToken"]

    def _read(self, key: str) -> list[Tick]:
        raw = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        return [Tick.from_dict(json.loads(line))
                for line in gzip.decompress(raw).splitlines() if line.strip()]

    def symbols_for(self, day: str) -> list[str]:
        base = f"{self.prefix}/date={day}/symbol="
        return sorted({k[len(base):].split("/", 1)[0] for k in self._keys(base)})

    def read_symbol(self, day: str, symbol: str) -> Iterator[Tick]:
        for key in self._keys(f"{self.prefix}/date={day}/symbol={symbol}/"):
            yield from self._read(key)

    def read_day(self, day: str, symbols: Iterable[str] | None = None) -> Iterator[Tick]:
        """All symbols for a day merged into one time-ordered stream."""
        chosen = list(symbols) if symbols else self.symbols_for(day)
        streams = [self.read_symbol(day, s) for s in chosen]
        yield from heapq.merge(*streams, key=lambda t: t.ts)
