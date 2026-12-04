"""Wire formats. Kept as plain JSON on purpose: easy to grep in S3, easy to replay."""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field


@dataclass(frozen=True, slots=True)
class Tick:
    symbol: str
    ts: float  # epoch seconds
    price: float
    volume: float

    def to_bytes(self) -> bytes:
        return json.dumps(asdict(self), separators=(",", ":")).encode()

    @classmethod
    def from_dict(cls, d: dict) -> Tick:
        return cls(str(d["symbol"]), float(d["ts"]), float(d["price"]), float(d["volume"]))

    @classmethod
    def from_bytes(cls, raw: bytes | str) -> Tick:
        return cls.from_dict(json.loads(raw))


@dataclass(slots=True)
class Anomaly:
    symbol: str
    ts: float
    price: float
    kind: str                       # price_shock | volume_burst | stale_feed | drift | sequence
    severity: float                 # how far past its own threshold, 1.0 == just over
    reasons: list[str] = field(default_factory=list)
    level: str = "info"             # info | major | extreme (see detector.level_of)

    def to_dict(self) -> dict:
        return asdict(self)

    def to_bytes(self) -> bytes:
        return json.dumps(self.to_dict(), separators=(",", ":")).encode()

    @classmethod
    def from_bytes(cls, raw: bytes | str) -> Anomaly:
        d = json.loads(raw)
        return cls(d["symbol"], float(d["ts"]), float(d["price"]), d["kind"],
                   float(d["severity"]), list(d.get("reasons", [])), d.get("level", "info"))
