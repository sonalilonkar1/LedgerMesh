"""Read Prometheus metrics for the LM-036 experiments, and say what could not be measured.

The first version of the experiment runner summed every sample of every process
under one name and treated a smaller counter as "no change". That hid three
failures:

* a family prefix such as ``ledgermesh_retries`` also matched the
  ``..._created`` timestamps,
* a restarted process (the Coordinator in ``coordinator-kill``) reports smaller
  counters, which the clamp turned into zero observations, and
* an endpoint that did not answer simply vanished from the total.

Here each sample keeps its endpoint and labels, only exact sample names are
read, a counter that went down is handled as a reset, and every result carries
a status instead of silently becoming 0.
"""

from __future__ import annotations

import re
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field

# name{label="value",...} value [timestamp]
_LINE = re.compile(
    r"^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{(?P<labels>.*)\})?"
    r"\s+(?P<value>\S+)(?:\s+-?\d+)?\s*$"
)
_LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')

Labels = tuple[tuple[str, str], ...]
SeriesKey = tuple[str, Labels]


def _unescape(value: str) -> str:
    return value.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")


def parse_exposition(text: str) -> dict[SeriesKey, float]:
    """Parse Prometheus text format into ``{(name, sorted labels): value}``.

    Comment and blank lines are skipped. A line that is not a sample raises, so a
    changed exposition format is noticed instead of producing an empty result.
    """
    samples: dict[SeriesKey, float] = {}
    for number, line in enumerate(text.splitlines(), start=1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = _LINE.match(line)
        if match is None:
            raise ValueError(f"line {number} is not a Prometheus sample: {line!r}")
        labels = tuple(
            sorted(
                (name, _unescape(value))
                for name, value in _LABEL.findall(match.group("labels") or "")
            )
        )
        try:
            value = float(match.group("value"))
        except ValueError as error:
            raise ValueError(f"line {number} has a non-numeric value: {line!r}") from error
        samples[(match.group("name"), labels)] = value
    return samples


@dataclass
class Snapshot:
    """One scrape of every endpoint: samples per endpoint, and why any failed."""

    samples: dict[str, dict[SeriesKey, float]] = field(default_factory=dict)
    failed: dict[str, str] = field(default_factory=dict)


def scrape(
    endpoints: Mapping[str, str],
    fetch: Callable[[str], str] | None = None,
) -> Snapshot:
    """Scrape ``{endpoint name: url}``. ``fetch`` replaces HTTP in tests."""
    fetch = fetch or _http_fetch
    snapshot = Snapshot()
    for name, url in endpoints.items():
        try:
            snapshot.samples[name] = parse_exposition(fetch(url))
        except (OSError, urllib.error.URLError, ValueError) as error:
            snapshot.failed[name] = f"{type(error).__name__}: {error}"[:120]
    return snapshot


def _http_fetch(url: str) -> str:
    with urllib.request.urlopen(url, timeout=3) as response:
        return response.read().decode()


@dataclass(frozen=True)
class Increase:
    """The growth of one metric between two snapshots, with how far to trust it.

    ``status`` is one of:

    * ``ok``: every endpoint answered both times and no counter went down,
    * ``lower_bound``: a process restarted (a counter went down or a series
      disappeared), so the true increase is at least ``value``,
    * ``partial``: some endpoints did not answer; ``value`` covers the rest,
    * ``unmeasured``: no endpoint answered both times.
    """

    value: float | None
    status: str
    resets: int = 0
    missing: tuple[str, ...] = ()

    @property
    def complete(self) -> bool:
        return self.status == "ok"


def increase(
    before: Snapshot,
    after: Snapshot,
    name: str,
    *,
    where: Mapping[str, str] | None = None,
) -> Increase:
    """Increase of the samples named exactly ``name``, summed over endpoints.

    ``where`` keeps only series whose labels include those pairs. A new series
    counts from zero. A counter that went down counts its new value (the process
    restarted), the same rule as Prometheus ``increase()``, and marks the result
    ``lower_bound`` because observations before the restart are gone. A series
    that vanished is also a restart.
    """
    wanted = tuple(sorted((where or {}).items()))

    def pick(series: Mapping[SeriesKey, float]) -> dict[Labels, float]:
        return {
            labels: value
            for (series_name, labels), value in series.items()
            if series_name == name and all(pair in labels for pair in wanted)
        }

    endpoints = sorted(
        set(before.samples) | set(before.failed) | set(after.samples) | set(after.failed)
    )
    missing = tuple(
        endpoint
        for endpoint in endpoints
        if endpoint in before.failed
        or endpoint in after.failed
        or endpoint not in before.samples
        or endpoint not in after.samples
    )
    measured = [endpoint for endpoint in endpoints if endpoint not in missing]
    if not measured:
        return Increase(None, "unmeasured", missing=missing)

    total = 0.0
    resets = 0
    for endpoint in measured:
        old, new = pick(before.samples[endpoint]), pick(after.samples[endpoint])
        for labels, value in new.items():
            previous = old.get(labels, 0.0)
            if value < previous:
                resets += 1
                total += value
            else:
                total += value - previous
        resets += sum(1 for labels in old if labels not in new)

    status = "lower_bound" if resets else ("partial" if missing else "ok")
    return Increase(round(total, 6), status, resets, missing)


@dataclass(frozen=True)
class Average:
    """A histogram's mean over the run: ``increase(_sum) / increase(_count)``."""

    value: float | None
    status: str
    observations: float | None

    @property
    def complete(self) -> bool:
        return self.status == "ok"


def average(before: Snapshot, after: Snapshot, family: str) -> Average:
    """Mean of histogram ``family``; ``no_observations`` is distinct from a failed scrape."""
    total = increase(before, after, f"{family}_sum")
    count = increase(before, after, f"{family}_count")
    if total.value is None or count.value is None:
        return Average(None, "unmeasured", None)
    status = total.status if total.status == count.status else _worse(total.status, count.status)
    if count.value == 0:
        # With a complete scrape this means nothing was observed; otherwise the
        # observations may have been lost to a restart or a missing endpoint.
        return Average(None, "no_observations" if status == "ok" else "unmeasured", 0.0)
    return Average(round(total.value / count.value, 6), status, count.value)


_ORDER = ("ok", "partial", "lower_bound", "unmeasured")


def _worse(first: str, second: str) -> str:
    return max(first, second, key=lambda status: _ORDER.index(status))


def describe(measurement: Increase | Average) -> str:
    """A short, CSV-friendly status such as ``ok`` or ``lower_bound(resets=2)``."""
    if isinstance(measurement, Increase):
        extra = []
        if measurement.resets:
            extra.append(f"resets={measurement.resets}")
        if measurement.missing:
            extra.append("missing=" + "+".join(measurement.missing))
        return measurement.status + (f"({','.join(extra)})" if extra else "")
    return measurement.status


def sample_names(snapshot: Snapshot) -> Iterable[str]:
    """Every metric name present, for a quick check that a family is exported at all."""
    return sorted({name for series in snapshot.samples.values() for name, _ in series})
