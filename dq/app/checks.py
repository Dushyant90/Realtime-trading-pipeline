"""Streaming data quality checks.

Unlike batch DQ frameworks (Great Expectations, Soda Core), streaming DQ
must handle:

  - Schema drift in flight (Avro registry validates this for us)
  - Late-arriving events (watermarks must be tunable)
  - Distribution drift over rolling windows (event count, null rates)
  - Duplicate keys from upstream replay

Each Check below is stateless or maintains a small rolling buffer.
Results emit to the dq.violations Kafka topic for downstream alerting.
"""
from __future__ import annotations

import abc
import json
import statistics
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque


@dataclass
class Violation:
    violation_id: str
    detected_at: int  # epoch millis
    check_name: str
    topic: str
    partition: int
    severity: str
    observed: str
    expected: str
    sample_payload: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "violation_id": self.violation_id,
            "detected_at": self.detected_at,
            "check_name": self.check_name,
            "topic": self.topic,
            "partition": self.partition,
            "severity": self.severity,
            "observed": self.observed,
            "expected": self.expected,
            "sample_payload": self.sample_payload,
        }


def _now_ms() -> int:
    return int(time.time() * 1000)


class StreamingCheck(abc.ABC):
    """A check applied event-by-event (or window-by-window) on a stream."""

    @property
    def name(self) -> str:
        return self.__class__.__name__

    @abc.abstractmethod
    def evaluate(self, event: dict[str, Any], topic: str, partition: int) -> Violation | None:
        ...

    def _violation(
        self, *, topic: str, partition: int, severity: str,
        observed: Any, expected: Any, payload: dict | None = None,
    ) -> Violation:
        return Violation(
            violation_id=str(uuid.uuid4()),
            detected_at=_now_ms(),
            check_name=self.name,
            topic=topic,
            partition=partition,
            severity=severity,
            observed=json.dumps(observed, default=str),
            expected=json.dumps(expected, default=str),
            sample_payload=json.dumps(payload, default=str) if payload else None,
        )


class NotNullField(StreamingCheck):
    """Fail if a critical field is null/missing."""
    def __init__(self, field_name: str, severity: str = "ERROR"):
        self.field_name = field_name
        self.severity = severity

    @property
    def name(self) -> str:
        return f"NotNullField[{self.field_name}]"

    def evaluate(self, event: dict[str, Any], topic: str, partition: int) -> Violation | None:
        if event.get(self.field_name) in (None, "", []):
            return self._violation(
                topic=topic, partition=partition, severity=self.severity,
                observed={self.field_name: event.get(self.field_name)},
                expected={"non_null": True}, payload=event,
            )
        return None


class ValueRange(StreamingCheck):
    """Fail if a numeric field is outside [low, high]."""
    def __init__(self, field_name: str, low: float, high: float, severity: str = "ERROR"):
        self.field_name = field_name
        self.low = low
        self.high = high
        self.severity = severity

    @property
    def name(self) -> str:
        return f"ValueRange[{self.field_name} in [{self.low},{self.high}]]"

    def evaluate(self, event: dict[str, Any], topic: str, partition: int) -> Violation | None:
        v = event.get(self.field_name)
        if v is None or not isinstance(v, (int, float)):
            return None  # NotNullField is responsible for this
        if not (self.low <= v <= self.high):
            return self._violation(
                topic=topic, partition=partition, severity=self.severity,
                observed=v, expected={"low": self.low, "high": self.high}, payload=event,
            )
        return None


class DuplicateKey(StreamingCheck):
    """Detect duplicate keys within a sliding window of N recent observations."""
    def __init__(self, key_field: str, window_size: int = 10_000, severity: str = "WARN"):
        self.key_field = key_field
        self.window_size = window_size
        self.severity = severity
        self._recent: Deque[str] = deque(maxlen=window_size)
        self._set: set[str] = set()

    @property
    def name(self) -> str:
        return f"DuplicateKey[{self.key_field}]"

    def evaluate(self, event: dict[str, Any], topic: str, partition: int) -> Violation | None:
        key = event.get(self.key_field)
        if key is None:
            return None
        key_s = str(key)
        if key_s in self._set:
            return self._violation(
                topic=topic, partition=partition, severity=self.severity,
                observed={"duplicate_key": key_s},
                expected={"unique_within_last_n": self.window_size}, payload=event,
            )
        if len(self._recent) >= self.window_size:
            evicted = self._recent.popleft()
            self._set.discard(evicted)
        self._recent.append(key_s)
        self._set.add(key_s)
        return None


class EventCountDrift(StreamingCheck):
    """Track per-second event count; alert if it deviates >N stddevs from rolling mean.

    This is a stateful check: caller must drive it once per "tick" via mark_tick(),
    not per event. evaluate() is a no-op for this check.
    """
    def __init__(self, window_secs: int = 60, threshold_stddev: float = 4.0):
        self.window_secs = window_secs
        self.threshold_stddev = threshold_stddev
        self._counts: Deque[int] = deque(maxlen=window_secs)
        self._current_tick_count = 0

    def evaluate(self, event: dict[str, Any], topic: str, partition: int) -> Violation | None:
        self._current_tick_count += 1
        return None

    def mark_tick(self, topic: str, partition: int) -> Violation | None:
        """Call once per second. Returns a Violation if the latest count is anomalous."""
        count = self._current_tick_count
        self._current_tick_count = 0

        violation: Violation | None = None
        if len(self._counts) >= 30:  # require 30s of warmup
            mean = statistics.mean(self._counts)
            stddev = statistics.stdev(self._counts)
            if stddev > 0:
                z = (count - mean) / stddev
                if abs(z) > self.threshold_stddev:
                    violation = self._violation(
                        topic=topic, partition=partition, severity="WARN",
                        observed={"count": count, "z": round(z, 2)},
                        expected={"mean": round(mean, 1), "stddev": round(stddev, 1)},
                    )
        self._counts.append(count)
        return violation
