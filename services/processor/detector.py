from __future__ import annotations

from dataclasses import dataclass
from collections import deque
from typing import Deque, Optional
import math


@dataclass
class WindowStats:
    count: int
    mean: float
    std: float
    min: float
    max: float

    def as_dict(self) -> dict:
        return {
            "count": self.count,
            "mean": round(self.mean, 6),
            "std": round(self.std, 6),
            "min": round(self.min, 6),
            "max": round(self.max, 6),
        }


class RollingWindow:
    def __init__(self, size: int):
        self.size = max(5, size)
        self.values: Deque[float] = deque(maxlen=self.size)

    def add(self, value: float) -> None:
        self.values.append(float(value))

    def stats(self) -> Optional[WindowStats]:
        n = len(self.values)
        if n == 0:
            return None
        vals = list(self.values)
        mean = sum(vals) / n
        var = sum((v - mean) ** 2 for v in vals) / n
        std = math.sqrt(var)
        return WindowStats(count=n, mean=mean, std=std, min=min(vals), max=max(vals))


# Per-sensor-type absolute sanity bounds (fallback guardrails)
ABSOLUTE_BOUNDS: dict[str, tuple[float, float]] = {
    "temperature": (-60.0, 150.0),
    "humidity": (0.0, 100.0),
    "pressure": (800.0, 1150.0),
    "vibration": (0.0, 100.0),
    "voltage": (150.0, 300.0),
}


@dataclass
class AnomalyResult:
    is_anomaly: bool
    score: float
    kind: str | None
    reason: str | None

    def as_dict(self) -> dict:
        return {
            "is_anomaly": self.is_anomaly,
            "score": round(self.score, 6),
            "kind": self.kind,
            "reason": self.reason,
        }


def detect(value: float, sensor_type: str, window: RollingWindow, z_threshold: float) -> AnomalyResult:
    """Detect anomalies using z-score over rolling window + absolute bounds.

    The window is expected to contain previous values (not yet including current value)
    so the current reading is evaluated against historical behavior.
    """
    # absolute bounds
    bounds = ABSOLUTE_BOUNDS.get(sensor_type)
    if bounds is not None:
        lo, hi = bounds
        if value < lo or value > hi:
            deviation = (lo - value) if value < lo else (value - hi)
            return AnomalyResult(
                is_anomaly=True,
                score=deviation,
                kind="out_of_range",
                reason=f"value {value} outside absolute bounds [{lo}, {hi}]",
            )

    stats = window.stats()
    if stats is None or stats.count < 10:
        # not enough history to judge
        return AnomalyResult(False, 0.0, None, None)

    std = stats.std if stats.std > 1e-9 else 1e-9
    z = abs(value - stats.mean) / std

    if z >= z_threshold:
        kind = "spike" if value > stats.mean else "drop"
        return AnomalyResult(
            is_anomaly=True,
            score=z,
            kind=kind,
            reason=f"z-score {z:.2f} >= {z_threshold} (mean={stats.mean:.3f}, std={stats.std:.3f})",
        )

    return AnomalyResult(False, z, None, None)
