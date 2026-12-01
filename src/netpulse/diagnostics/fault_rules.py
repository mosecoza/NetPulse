"""Fault rules of SPEC table 3.3: per-tick assessment, windows and evidence.

Each rule classifies a tick with two independent verdicts:

* ``breach``: the whole trigger condition holds for this tick. N-of-M windows
  count breaching ticks, so a conjunction is evaluated per tick, not per window.
* ``healthy``: the tick qualifies for the clear-recovery window.

A tick that is neither breaching nor healthy is neutral: it can neither confirm a
fault nor count towards its recovery.

Decisions where the SPEC is ambiguous (the conservative reading is always taken, so
a doubtful tick never raises an alert):

* Gateway healthy means a reply with RTT < 15.0 ms on that tick.
* A target's RTT is its ICMP RTT, else its TCP:443 fallback RTT. A target has
  "fully failed" only when ICMP failed and the TCP:443 fallback was attempted and
  failed too; ISP_OUTAGE and the failure side of ISP_CONGESTION need that.
* Missing data (no Wi-Fi block, ``arp_ok`` None, RSSI unknown while connected, no
  reachable external for the upstream delta) makes a rule non-breaching.
* Gateway jitter is the absolute difference of consecutive gateway RTTs. A
  WIFI_CONGESTION tick is healthy on gateway RTT < 40.0 ms alone, so the first
  sub-40 ms sample after a spike starts the recovery run even though its jitter is
  high.
* WIFI_CONGESTION uses the highest reachable external RTT for the upstream delta.
* ISP_CONGESTION counts a target as degraded when fully failed or RTT > 150.0 ms,
  needs both degraded, and excludes ticks where both fully failed (ISP_OUTAGE).
  ISP_CONGESTION recovery needs both targets reachable below 80.0 ms.
* LOCAL_WIFI_DROP and ROUTER_HANG recover once the gateway replies; ISP_OUTAGE
  recovers once any external target is reachable.
* DNS_FAILURE only assesses ticks that carry a DNS block, requires a successful
  external TCP:443 control, and recovers on one system DNS success per probe.
* The table's EXT_TIMEOUT corroborating signal for LOCAL_WIFI_DROP is reported as
  EXT_ICMP_TIMEOUT because SignalCode has no EXT_TIMEOUT. A corroborating signal is
  reported only when it actually holds, so confidence follows the evidence.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

from netpulse.core.enums import FaultCode, SignalCode
from netpulse.diagnostics.evidence import Signal
from netpulse.diagnostics.observation import ExternalProbe, Observation

GATEWAY_OK_MS = 15.0
WIFI_WEAK_DBM = -85
WIFI_STRONG_DBM = -75
CONGESTED_GATEWAY_MS = 100.0
CONGESTED_JITTER_MS = 40.0
FLAT_UPSTREAM_DELTA_MS = 30.0
WIFI_RECOVERED_GATEWAY_MS = 40.0
HIGH_EXTERNAL_MS = 150.0
RECOVERED_EXTERNAL_MS = 80.0


@dataclass(frozen=True, slots=True)
class Assessment:
    """Both verdicts may hold only for a WIFI_CONGESTION jitter spike that ends below
    40 ms; the machine's recovery logic then uses ``healthy`` alone."""

    breach: bool
    healthy: bool


Assess = Callable[[Observation, Observation | None], Assessment | None]
BuildSignals = Callable[[Sequence[Observation], Sequence[Observation], float], list[Signal]]


@dataclass(frozen=True, slots=True)
class FaultRule:
    code: FaultCode
    required: int
    window: int
    min_duration_s: float
    recovery_samples: int
    description: str
    assess: Assess
    signals: BuildSignals


def _gateway_ok(obs: Observation) -> bool:
    rtt = obs.gateway_rtt_ms
    return rtt is not None and rtt < GATEWAY_OK_MS


def _wifi_down_or_weak(obs: Observation) -> bool:
    wifi = obs.wifi
    if wifi is None:
        return False
    return not wifi.connected or (wifi.rssi_dbm is not None and wifi.rssi_dbm < WIFI_WEAK_DBM)


def _wifi_strong(obs: Observation) -> bool:
    wifi = obs.wifi
    return (
        wifi is not None
        and wifi.connected
        and wifi.rssi_dbm is not None
        and wifi.rssi_dbm >= WIFI_STRONG_DBM
    )


def _both_icmp_failed(obs: Observation) -> bool:
    return all(probe.icmp_failed for probe in obs.externals)


def _both_fully_failed(obs: Observation) -> bool:
    return all(probe.fully_failed for probe in obs.externals)


def _both_reachable(obs: Observation) -> bool:
    return all(probe.reachable for probe in obs.externals)


def _reachable_rtts(obs: Observation) -> list[float]:
    return [probe.rtt_ms for probe in obs.externals if probe.rtt_ms is not None]


def _share(window: Sequence[Observation], holds: Callable[[Observation], bool]) -> float:
    return 100.0 * sum(1 for obs in window if holds(obs)) / len(window)


def _mean(values: Sequence[float]) -> float:
    return sum(values) / len(values)


def _gateway_rtts(observations: Sequence[Observation]) -> list[float]:
    return [obs.gateway_rtt_ms for obs in observations if obs.gateway_rtt_ms is not None]


def _upstream_delta(obs: Observation) -> float | None:
    rtts = _reachable_rtts(obs)
    if obs.gateway_rtt_ms is None or not rtts:
        return None
    return max(rtts) - obs.gateway_rtt_ms


def _gateway_jitter(obs: Observation, previous: Observation | None) -> float | None:
    if previous is None or obs.gateway_rtt_ms is None or previous.gateway_rtt_ms is None:
        return None
    return abs(obs.gateway_rtt_ms - previous.gateway_rtt_ms)


def _degraded(probe: ExternalProbe) -> bool:
    rtt = probe.rtt_ms
    return probe.fully_failed or (rtt is not None and rtt > HIGH_EXTERNAL_MS)


def _assess_local_wifi_drop(obs: Observation, _previous: Observation | None) -> Assessment:
    timeout = obs.gateway_rtt_ms is None
    return Assessment(breach=timeout and _wifi_down_or_weak(obs), healthy=not timeout)


def _signals_local_wifi_drop(
    window: Sequence[Observation], _breaching: Sequence[Observation], threshold_pct: float
) -> list[Signal]:
    signals = [
        Signal(
            SignalCode.GATEWAY_TIMEOUT,
            _share(window, lambda obs: obs.gateway_rtt_ms is None),
            threshold_pct,
            "loss_pct",
        )
    ]
    external_share = _share(window, _both_icmp_failed)
    if external_share >= threshold_pct:
        signals.append(Signal(SignalCode.EXT_ICMP_TIMEOUT, external_share, threshold_pct, "loss_pct"))
    signals.append(
        Signal(
            SignalCode.WIFI_DISCONNECTED_OR_WEAK,
            _share(window, _wifi_down_or_weak),
            threshold_pct,
            "pct",
        )
    )
    return signals


def _assess_router_hang(obs: Observation, _previous: Observation | None) -> Assessment:
    timeout = obs.gateway_rtt_ms is None
    breach = timeout and _wifi_strong(obs) and obs.arp_ok is False
    return Assessment(breach=breach, healthy=not timeout)


def _signals_router_hang(
    window: Sequence[Observation], _breaching: Sequence[Observation], threshold_pct: float
) -> list[Signal]:
    return [
        Signal(SignalCode.WIFI_CONNECTED, _share(window, _wifi_strong), threshold_pct, "pct"),
        Signal(
            SignalCode.ARP_STALE,
            _share(window, lambda obs: obs.arp_ok is False),
            threshold_pct,
            "pct",
        ),
        Signal(
            SignalCode.GATEWAY_TIMEOUT,
            _share(window, lambda obs: obs.gateway_rtt_ms is None),
            threshold_pct,
            "loss_pct",
        ),
    ]


def _assess_isp_outage(obs: Observation, _previous: Observation | None) -> Assessment:
    return Assessment(
        breach=_gateway_ok(obs) and _both_fully_failed(obs),
        healthy=any(probe.reachable for probe in obs.externals),
    )


def _signals_isp_outage(
    window: Sequence[Observation], breaching: Sequence[Observation], threshold_pct: float
) -> list[Signal]:
    return [
        Signal(SignalCode.GATEWAY_OK, _mean(_gateway_rtts(breaching)), GATEWAY_OK_MS, "ms"),
        Signal(SignalCode.EXT_ICMP_TIMEOUT, _share(window, _both_icmp_failed), threshold_pct, "loss_pct"),
        Signal(
            SignalCode.EXT_TCP443_TIMEOUT, _share(window, _both_fully_failed), threshold_pct, "loss_pct"
        ),
    ]


def _assess_wifi_congestion(obs: Observation, previous: Observation | None) -> Assessment:
    rtt = obs.gateway_rtt_ms
    if rtt is None:
        return Assessment(breach=False, healthy=False)
    jitter = _gateway_jitter(obs, previous)
    slow = rtt > CONGESTED_GATEWAY_MS or (jitter is not None and jitter > CONGESTED_JITTER_MS)
    delta = _upstream_delta(obs)
    flat = delta is not None and delta < FLAT_UPSTREAM_DELTA_MS
    return Assessment(breach=slow and flat, healthy=rtt < WIFI_RECOVERED_GATEWAY_MS)


def _signals_wifi_congestion(
    _window: Sequence[Observation], breaching: Sequence[Observation], _threshold_pct: float
) -> list[Signal]:
    deltas = [delta for obs in breaching if (delta := _upstream_delta(obs)) is not None]
    return [
        Signal(
            SignalCode.GATEWAY_HIGH_RTT,
            _mean(_gateway_rtts(breaching)),
            CONGESTED_GATEWAY_MS,
            "ms",
        ),
        Signal(SignalCode.UPSTREAM_DELTA_FLAT, _mean(deltas), FLAT_UPSTREAM_DELTA_MS, "ms"),
    ]


def _assess_isp_congestion(obs: Observation, _previous: Observation | None) -> Assessment:
    breach = (
        _gateway_ok(obs)
        and all(_degraded(probe) for probe in obs.externals)
        and not _both_fully_failed(obs)
    )
    healthy = _both_reachable(obs) and all(
        rtt < RECOVERED_EXTERNAL_MS for rtt in _reachable_rtts(obs)
    )
    return Assessment(breach=breach, healthy=healthy)


def _signals_isp_congestion(
    _window: Sequence[Observation], breaching: Sequence[Observation], _threshold_pct: float
) -> list[Signal]:
    rtts = [rtt for obs in breaching for rtt in _reachable_rtts(obs)]
    return [
        Signal(SignalCode.GATEWAY_OK, _mean(_gateway_rtts(breaching)), GATEWAY_OK_MS, "ms"),
        Signal(SignalCode.EXT_HIGH_RTT_OR_LOSS, _mean(rtts), HIGH_EXTERNAL_MS, "ms"),
    ]


def _assess_dns_failure(obs: Observation, _previous: Observation | None) -> Assessment | None:
    dns = obs.dns
    if dns is None:
        return None
    breach = (
        _gateway_ok(obs)
        and any(probe.tcp_attempted and probe.tcp_rtt_ms is not None for probe in obs.externals)
        and dns.system_rtt_ms is None
        and dns.doh_rtt_ms is not None
    )
    return Assessment(breach=breach, healthy=dns.system_rtt_ms is not None)


def _signals_dns_failure(
    window: Sequence[Observation], _breaching: Sequence[Observation], threshold_pct: float
) -> list[Signal]:
    return [
        Signal(
            SignalCode.TRANSPORT_OK,
            _share(window, lambda obs: not any(
                probe.tcp_attempted and probe.tcp_rtt_ms is not None for probe in obs.externals
            )),
            0.0,
            "loss_pct",
        ),
        Signal(
            SignalCode.SYS_DNS_FAIL,
            _share(window, lambda obs: obs.dns is not None and obs.dns.system_rtt_ms is None),
            threshold_pct,
            "loss_pct",
        ),
        Signal(
            SignalCode.DOH_CONTROL_OK,
            _share(window, lambda obs: obs.dns is not None and obs.dns.doh_rtt_ms is None),
            0.0,
            "loss_pct",
        ),
    ]


RULES: tuple[FaultRule, ...] = (
    FaultRule(
        FaultCode.LOCAL_WIFI_DROP, 4, 5, 5.0, 10,
        "Gateway unreachable while Wi-Fi is disconnected or weak",
        _assess_local_wifi_drop, _signals_local_wifi_drop,
    ),
    FaultRule(
        FaultCode.ROUTER_HANG, 4, 5, 5.0, 10,
        "Gateway unreachable while Wi-Fi is connected and ARP fails",
        _assess_router_hang, _signals_router_hang,
    ),
    FaultRule(
        FaultCode.ISP_OUTAGE, 4, 5, 5.0, 10,
        "Gateway healthy but both external targets unreachable (ICMP and TCP:443)",
        _assess_isp_outage, _signals_isp_outage,
    ),
    FaultRule(
        FaultCode.WIFI_CONGESTION, 6, 10, 10.0, 10,
        "High gateway latency with flat upstream delta",
        _assess_wifi_congestion, _signals_wifi_congestion,
    ),
    FaultRule(
        FaultCode.ISP_CONGESTION, 6, 10, 10.0, 10,
        "Gateway healthy but external targets slow or lossy",
        _assess_isp_congestion, _signals_isp_congestion,
    ),
    FaultRule(
        FaultCode.DNS_FAILURE, 2, 2, 10.0, 2,
        "System DNS failing while transport and DoH control succeed",
        _assess_dns_failure, _signals_dns_failure,
    ),
)
