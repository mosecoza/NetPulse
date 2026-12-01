"""Probe drivers and the 1 s probe cadence (SPEC section 3.2).

Probing is split into injectable drivers (Protocols) and a :class:`ProbeRunner`
that schedules them and yields one :class:`Observation` per tick. Real asyncio
drivers exist for TCP:443 connects, system DNS and the DoH control check. The real
ICMP driver and gateway auto-detection are Phase 2: only the :class:`IcmpDriver`
Protocol is defined and the gateway IP is an input of :class:`ProbeTargets`.

Every driver returns a round-trip time in milliseconds, or ``None`` on timeout or
failure. The runner enforces each timeout itself, so a misbehaving driver cannot
stall a tick, and turns driver exceptions into ``None``. Cancellation is never
swallowed.

Cadence: tick N starts at its nominal monotonic time (start + N x interval) no
matter how long earlier ticks' slower probes take (an ICMP timeout followed by the
TCP fallback exceeds one interval). Ticks may overlap, with at most
``MAX_IN_FLIGHT_TICKS`` unyielded at once; a tick that would exceed the bound, or
that is a whole interval late (a stalled loop), is skipped with a WARNING rather
than started late or queued. Observations are yielded in tick order, each stamped
with its own tick-start readings, so consumers see non-decreasing monotonic time.
"""

from __future__ import annotations

import asyncio
import http.client
import ipaddress
import json
import logging
import math
import socket
import time
import urllib.request
import uuid
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from netpulse.core.clock import Clock
from netpulse.diagnostics.observation import DnsProbe, ExternalProbe, Observation

logger = logging.getLogger(__name__)

MAX_IN_FLIGHT_TICKS = 3
PROBE_DOMAIN_SUFFIX = ".netpulse-probe.invalid"
DOH_URL = "https://1.1.1.1/dns-query?name=example.com&type=A"
_DOH_MAX_BODY_BYTES = 65536
# getaddrinfo errors that still prove the resolver answered (NXDOMAIN-style replies).
_RESOLVER_ANSWERED = frozenset(
    code for code in (socket.EAI_NONAME, getattr(socket, "EAI_NODATA", None)) if code is not None
)


class IcmpDriver(Protocol):
    async def ping(self, host: str, timeout_s: float) -> float | None: ...


class TcpConnectDriver(Protocol):
    async def connect(self, host: str, port: int, timeout_s: float) -> float | None: ...


class SystemDnsDriver(Protocol):
    async def resolve(self, name: str, timeout_s: float) -> float | None: ...


class DohDriver(Protocol):
    async def query(self, timeout_s: float) -> float | None: ...


def random_probe_name() -> str:
    """An uncached, randomized name under the reserved .invalid TLD."""
    return f"{uuid.uuid4()}{PROBE_DOMAIN_SUFFIX}"


class AsyncioTcpConnectDriver:
    async def connect(self, host: str, port: int, timeout_s: float) -> float | None:
        start = time.monotonic()
        try:
            _, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout_s)
        except (OSError, TimeoutError):
            return None
        rtt_ms = (time.monotonic() - start) * 1000.0
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass
        return rtt_ms


class AsyncioSystemDnsDriver:
    """Resolves a random `.invalid` name through the OS resolver.

    The name never exists, so an NXDOMAIN-style error (or a hijacked answer) is taken
    to prove the resolver is working; timeouts and temporary or server failures are
    failures.

    Platform limitation (assumption, not verified on real Windows hosts): on Windows
    the error WSAHOST_NOT_FOUND (11001, which Python maps to ``EAI_NONAME``) is
    reported for a genuine NXDOMAIN but may also be reported when the configured DNS
    servers are unreachable. Such an outage could then be classified as a working
    resolver. The consequence is a missed DNS_FAILURE (a false negative), never a
    false alert: DNS_FAILURE also requires a healthy gateway, reachable externals and
    a successful DoH control query.
    """

    async def resolve(self, name: str, timeout_s: float) -> float | None:
        loop = asyncio.get_running_loop()
        start = time.monotonic()
        try:
            await asyncio.wait_for(loop.getaddrinfo(name, None, type=socket.SOCK_STREAM), timeout_s)
        except socket.gaierror as exc:
            if exc.errno not in _RESOLVER_ANSWERED:
                return None
        except (OSError, TimeoutError):
            return None
        return (time.monotonic() - start) * 1000.0


class UrllibDohDriver:
    """DoH control check against 1.1.1.1 using urllib in a worker thread.

    The socket timeout bounds the worker thread, which cannot be cancelled once a
    call has started.
    """

    async def query(self, timeout_s: float) -> float | None:
        start = time.monotonic()
        try:
            answered = await asyncio.wait_for(asyncio.to_thread(self._fetch, timeout_s), timeout_s)
        except (OSError, TimeoutError, ValueError, http.client.HTTPException):
            return None
        return (time.monotonic() - start) * 1000.0 if answered else None

    @staticmethod
    def _fetch(timeout_s: float) -> bool:
        request = urllib.request.Request(DOH_URL, headers={"Accept": "application/dns-json"})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=timeout_s) as response:
            body = json.loads(response.read(_DOH_MAX_BODY_BYTES))
            return bool(response.status == 200 and isinstance(body, dict) and body.get("Status") == 0)


@dataclass(frozen=True, slots=True)
class ProbeTargets:
    """Probe targets; the gateway IP is supplied by the caller (Phase 2 detects it)."""

    gateway_ip: str
    primary: str = "1.1.1.1"
    secondary: str = "9.9.9.9"
    tcp_fallbacks: tuple[str, str] = ("1.1.1.1", "8.8.8.8")
    tcp_port: int = 443

    def __post_init__(self) -> None:
        for address in (self.gateway_ip, self.primary, self.secondary, *self.tcp_fallbacks):
            ipaddress.ip_address(address)
        if not 0 < self.tcp_port < 65536:
            raise ValueError("tcp_port out of range")


@dataclass(frozen=True, slots=True)
class ProbeTimeouts:
    """Per-probe monotonic timeouts in seconds (SPEC section 3.2)."""

    gateway: float = 0.8
    external: float = 1.0
    tcp: float = 1.0
    dns: float = 1.5

    def __post_init__(self) -> None:
        if any(not math.isfinite(value) or value <= 0 for value in (
            self.gateway, self.external, self.tcp, self.dns
        )):
            raise ValueError("probe timeouts must be finite and positive")


@dataclass(frozen=True, slots=True)
class ProbeDrivers:
    icmp: IcmpDriver
    tcp: TcpConnectDriver
    system_dns: SystemDnsDriver
    doh: DohDriver


@dataclass(frozen=True, slots=True)
class RunnerConfig:
    timeouts: ProbeTimeouts = field(default_factory=ProbeTimeouts)
    interval_s: float = 1.0
    dns_every: int = 5

    def __post_init__(self) -> None:
        if not math.isfinite(self.interval_s) or self.interval_s <= 0:
            raise ValueError("interval_s must be finite and positive")
        if isinstance(self.dns_every, bool) or not isinstance(self.dns_every, int) or self.dns_every < 1:
            raise ValueError("dns_every must be an integer of at least 1")


class ProbeRunner:
    def __init__(
        self,
        targets: ProbeTargets,
        drivers: ProbeDrivers,
        clock: Clock,
        *,
        config: RunnerConfig | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._targets = targets
        self._drivers = drivers
        self._clock = clock
        self._config = config or RunnerConfig()
        self._sleep = sleep

    async def observations(self) -> AsyncGenerator[Observation, None]:
        """Yield one observation per tick, in tick order, until cancelled or closed."""
        interval = self._config.interval_s
        start = self._clock.monotonic()
        in_flight: deque[asyncio.Task[Observation]] = deque()
        index = 0
        try:
            while True:
                now = self._clock.monotonic()
                nominal = start + index * interval
                if in_flight and in_flight[0].done():
                    yield in_flight.popleft().result()
                elif now >= nominal:
                    self._start_tick(index, now - nominal, now, in_flight)
                    index += 1
                else:
                    await self._wait_for_event(nominal - now, in_flight)
        finally:
            for task in in_flight:
                task.cancel()
            await asyncio.gather(*in_flight, return_exceptions=True)

    def _start_tick(
        self, index: int, late_s: float, now: float, in_flight: deque[asyncio.Task[Observation]]
    ) -> None:
        config = self._config
        if len(in_flight) >= MAX_IN_FLIGHT_TICKS or late_s >= config.interval_s:
            logger.warning(
                "probe tick skipped",
                extra={
                    "event": "probe_tick_skipped",
                    "tick": index,
                    "in_flight": len(in_flight),
                    "late_s": round(late_s, 3),
                },
            )
            return
        in_flight.append(
            asyncio.create_task(
                self._probe_tick(
                    with_dns=index % config.dns_every == 0,
                    timestamp_utc=self._clock.utc_now(),
                    monotonic=now,
                )
            )
        )

    async def _wait_for_event(
        self, delay_s: float, in_flight: deque[asyncio.Task[Observation]]
    ) -> None:
        """Wait until the next tick is due or the oldest tick completes."""
        sleeper = asyncio.ensure_future(self._sleep(delay_s))
        try:
            await asyncio.wait(
                {sleeper, *list(in_flight)[:1]},
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            sleeper.cancel()
            await asyncio.gather(sleeper, return_exceptions=True)

    async def _probe_tick(
        self, *, with_dns: bool, timestamp_utc: datetime, monotonic: float
    ) -> Observation:
        """Run one tick's probes concurrently (at most five tasks)."""
        targets, drivers, timeouts = self._targets, self._drivers, self._config.timeouts
        async with asyncio.TaskGroup() as group:
            gateway = group.create_task(
                _bounded(lambda t: drivers.icmp.ping(targets.gateway_ip, t), timeouts.gateway)
            )
            primary = group.create_task(
                self._probe_external(targets.primary, targets.tcp_fallbacks[0], with_dns)
            )
            secondary = group.create_task(
                self._probe_external(targets.secondary, targets.tcp_fallbacks[1], with_dns)
            )
            system_dns = doh = None
            if with_dns:
                name = random_probe_name()
                system_dns = group.create_task(
                    _bounded(lambda t: drivers.system_dns.resolve(name, t), timeouts.dns)
                )
                doh = group.create_task(_bounded(drivers.doh.query, timeouts.dns))
        return Observation(
            timestamp_utc=timestamp_utc,
            monotonic=monotonic,
            gateway_rtt_ms=gateway.result(),
            primary=primary.result(),
            secondary=secondary.result(),
            dns=DnsProbe(system_dns.result(), doh.result())
            if system_dns is not None and doh is not None
            else None,
        )

    async def _probe_external(self, host: str, tcp_host: str, check_tcp: bool) -> ExternalProbe:
        drivers, timeouts, port = self._drivers, self._config.timeouts, self._targets.tcp_port
        icmp_rtt = await _bounded(lambda t: drivers.icmp.ping(host, t), timeouts.external)
        if icmp_rtt is not None and not check_tcp:
            return ExternalProbe(icmp_rtt)
        tcp_rtt = await _bounded(lambda t: drivers.tcp.connect(tcp_host, port, t), timeouts.tcp)
        return ExternalProbe(icmp_rtt, tcp_rtt, tcp_attempted=True)


async def _bounded(
    call: Callable[[float], Awaitable[float | None]], timeout_s: float
) -> float | None:
    """Run one probe within its timeout; any failure or invalid RTT becomes None."""
    try:
        rtt_ms = await asyncio.wait_for(call(timeout_s), timeout_s)
    except TimeoutError:
        return None
    except Exception as exc:
        logger.debug("probe failed", extra={"error_type": type(exc).__name__})
        return None
    if rtt_ms is None or not math.isfinite(rtt_ms) or rtt_ms < 0:
        return None
    return rtt_ms
