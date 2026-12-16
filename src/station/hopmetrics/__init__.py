from __future__ import annotations

import threading
from collections import defaultdict
from typing import Any

_LOCK = threading.Lock()
_COUNTS: dict[tuple[str, str], int] = defaultdict(int)
_SUM_MS: dict[tuple[str, str], float] = defaultdict(float)
_SAMPLES: dict[tuple[str, str], list[float]] = defaultdict(list)
_SAMPLE_POS: dict[tuple[str, str], int] = defaultdict(int)
_SAMPLE_CAP = 4096
_BUCKETS_S = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 2.5, 5.0, 10.0)
_HIST_COUNT: dict[tuple[str, str], int] = defaultdict(int)
_HIST_SUM_S: dict[tuple[str, str], float] = defaultdict(float)
_HIST_BUCKET: dict[tuple[str, str, str], int] = defaultdict(int)

def _le_label(le: float) -> str:
    return format(le, "g")

def _label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')

def observe(flow: str, outcome: str, duration_ms: float) -> None:
    flow = (flow or "").strip()
    if not flow:
        return
    outcome = (outcome or "unknown").strip() or "unknown"
    if duration_ms < 0:
        duration_ms = 0.0
    key = (flow, outcome)
    seconds = duration_ms / 1000.0
    with _LOCK:
        _COUNTS[key] += 1
        _SUM_MS[key] += duration_ms
        _HIST_COUNT[key] += 1
        _HIST_SUM_S[key] += seconds
        for le in _BUCKETS_S:
            if seconds <= le:
                _HIST_BUCKET[(flow, outcome, _le_label(le))] += 1
        _HIST_BUCKET[(flow, outcome, "+Inf")] += 1
        buf = _SAMPLES[key]
        if len(buf) < _SAMPLE_CAP:
            buf.append(duration_ms)
        else:
            pos = _SAMPLE_POS[key] % _SAMPLE_CAP
            buf[pos] = duration_ms
            _SAMPLE_POS[key] = pos + 1

def _percentile(sorted_vals: list[float], p: int) -> float:
    if not sorted_vals:
        return 0.0
    if p <= 0:
        return sorted_vals[0]
    if p >= 100:
        return sorted_vals[-1]
    idx = (p * len(sorted_vals)) // 100
    if idx >= len(sorted_vals):
        idx = len(sorted_vals) - 1
    return sorted_vals[idx]

def snapshot() -> list[dict[str, Any]]:
    with _LOCK:
        items = []
        for (flow, outcome), count in _COUNTS.items():
            samples = sorted(_SAMPLES.get((flow, outcome), []))
            items.append(
                {
                    "flow": flow,
                    "outcome": outcome,
                    "count": count,
                    "sum_ms": _SUM_MS.get((flow, outcome), 0.0),
                    "p50_ms": _percentile(samples, 50),
                    "p90_ms": _percentile(samples, 90),
                    "p99_ms": _percentile(samples, 99),
                }
            )
        return items

def render_prometheus(prefix: str = "station") -> str:
    prefix = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in (prefix or "station"))
    lines = [f"# TYPE {prefix}_hop_completions_total counter"]
    with _LOCK:
        for (flow, outcome), count in sorted(_COUNTS.items()):
            flow_label = _label(flow)
            outcome_label = _label(outcome)
            lines.append(
                f'{prefix}_hop_completions_total{{flow="{flow_label}",outcome="{outcome_label}"}} {count}'
            )
        lines.append(f"# TYPE {prefix}_hop_duration_ms_sum counter")
        for (flow, outcome), total in sorted(_SUM_MS.items()):
            lines.append(
                f'{prefix}_hop_duration_ms_sum{{flow="{_label(flow)}",outcome="{_label(outcome)}"}} {total}'
            )
        lines.append(f"# TYPE {prefix}_hop_duration_seconds histogram")
        les = [_le_label(le) for le in _BUCKETS_S] + ["+Inf"]
        for flow, outcome in sorted(_HIST_COUNT):
            flow_label = _label(flow)
            outcome_label = _label(outcome)
            for le in les:
                count = _HIST_BUCKET.get((flow, outcome, le), 0)
                lines.append(
                    f'{prefix}_hop_duration_seconds_bucket{{flow="{flow_label}",outcome="{outcome_label}",le="{le}"}} {count}'
                )
            lines.append(
                f'{prefix}_hop_duration_seconds_sum{{flow="{flow_label}",outcome="{outcome_label}"}} {_HIST_SUM_S[flow, outcome]}'
            )
            lines.append(
                f'{prefix}_hop_duration_seconds_count{{flow="{flow_label}",outcome="{outcome_label}"}} {_HIST_COUNT[flow, outcome]}'
            )
    return "\n".join(lines) + "\n"
