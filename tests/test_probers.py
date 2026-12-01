"""Probe runner cadence, fallback and timeout behaviour, and the real asyncio drivers."""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import socket
import unittest
import urllib.error
import uuid
from collections.abc import Callable
from unittest import mock

from support import ManualClock

from netpulse.core.enums import FaultCode, SystemState
from netpulse.diagnostics.engine import DiagnosticEngine
from netpulse.diagnostics.events import FaultOpened
from netpulse.diagnostics.observation import ExternalProbe, Observation
from netpulse.diagnostics.probers import (
    DOH_URL,
    PROBE_DOMAIN_SUFFIX,
    AsyncioSystemDnsDriver,
    AsyncioTcpConnectDriver,
    ProbeDrivers,
    ProbeRunner,
    ProbeTargets,
    ProbeTimeouts,
    RunnerConfig,
    UrllibDohDriver,
    random_probe_name,
)

GATEWAY = "192.168.1.1"
HANG = object()


class Scripted:
    """Records calls; `result(*args)` returns an RTT, None, an exception or HANG."""

    def __init__(self, result: Callable[..., object] = lambda *args: 2.0) -> None:
        self.calls: list[tuple] = []
        self.cancelled = 0
        self.started = asyncio.Event()
        self._result = result

    async def _call(self, *args: object) -> float | None:
        self.calls.append(args)
        outcome = self._result(*args)
        if outcome is HANG:
            self.started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled += 1
                raise
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome  # type: ignore[return-value]

    async def ping(self, host: str, timeout_s: float) -> float | None:
        return await self._call(host, timeout_s)

    async def connect(self, host: str, port: int, timeout_s: float) -> float | None:
        return await self._call(host, port, timeout_s)

    async def resolve(self, name: str, timeout_s: float) -> float | None:
        return await self._call(name, timeout_s)

    async def query(self, timeout_s: float) -> float | None:
        return await self._call(timeout_s)


class FakeSleep:
    """Advances the manual clock instead of sleeping."""

    def __init__(self, clock: ManualClock) -> None:
        self.delays: list[float] = []
        self._clock = clock

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
        self._clock.advance(delay)
        await asyncio.sleep(0)


class Rig:
    def __init__(
        self,
        *,
        icmp: Scripted | None = None,
        tcp: Scripted | None = None,
        dns: Scripted | None = None,
        doh: Scripted | None = None,
        config: RunnerConfig | None = None,
    ) -> None:
        self.clock = ManualClock()
        self.icmp = icmp or Scripted()
        self.tcp = tcp or Scripted()
        self.dns = dns or Scripted()
        self.doh = doh or Scripted()
        self.sleep = FakeSleep(self.clock)
        self.runner = ProbeRunner(
            ProbeTargets(gateway_ip=GATEWAY),
            ProbeDrivers(self.icmp, self.tcp, self.dns, self.doh),
            self.clock,
            config=config,
            sleep=self.sleep,
        )

    async def collect(self, count: int) -> list[Observation]:
        observations: list[Observation] = []
        async with contextlib.aclosing(self.runner.observations()) as stream:
            async for observation in stream:
                observations.append(observation)
                if len(observations) == count:
                    break
        return observations


def other_tasks() -> set[asyncio.Task]:
    return asyncio.all_tasks() - {asyncio.current_task()}


class TargetsTests(unittest.TestCase):
    def test_defaults_follow_spec(self) -> None:
        targets = ProbeTargets(gateway_ip=GATEWAY)
        self.assertEqual((targets.primary, targets.secondary), ("1.1.1.1", "9.9.9.9"))
        self.assertEqual(targets.tcp_fallbacks, ("1.1.1.1", "8.8.8.8"))
        self.assertEqual(targets.tcp_port, 443)
        timeouts = ProbeTimeouts()
        self.assertEqual(
            (timeouts.gateway, timeouts.external, timeouts.tcp, timeouts.dns), (0.8, 1.0, 1.0, 1.5)
        )

    def test_invalid_inputs_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            ProbeTargets(gateway_ip="not-an-ip")
        with self.assertRaises(ValueError):
            ProbeTargets(gateway_ip=GATEWAY, tcp_port=0)
        with self.assertRaises(ValueError):
            RunnerConfig(interval_s=0)
        with self.assertRaises(ValueError):
            RunnerConfig(dns_every=0)

    def test_nonfinite_or_nonpositive_probe_timing_is_rejected(self) -> None:
        for field in ("gateway", "external", "tcp", "dns"):
            for value in (0, -1, float("inf"), float("nan")):
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    ProbeTimeouts(**{field: value})
        for value in (0, -1, float("inf"), float("nan")):
            with self.subTest(interval=value), self.assertRaises(ValueError):
                RunnerConfig(interval_s=value)
        for value in (0, 1.5, True):
            with self.subTest(dns_every=value), self.assertRaises(ValueError):
                RunnerConfig(dns_every=value)

    def test_probe_names_are_random_uuid_labels_under_the_invalid_tld(self) -> None:
        names = {random_probe_name() for _ in range(50)}
        self.assertEqual(len(names), 50)
        for name in names:
            self.assertTrue(name.endswith(".netpulse-probe.invalid"))
            self.assertEqual(uuid.UUID(name.removesuffix(PROBE_DOMAIN_SUFFIX)).version, 4)


class RunnerCadenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_second_ticks_with_dns_on_every_fifth(self) -> None:
        rig = Rig()
        observations = await rig.collect(11)
        stamps = [observation.monotonic for observation in observations]
        self.assertEqual([b - a for a, b in zip(stamps, stamps[1:])], [1.0] * 10)
        self.assertTrue(all(delay == 1.0 for delay in rig.sleep.delays))
        self.assertEqual(
            [index for index, observation in enumerate(observations) if observation.dns is not None],
            [0, 5, 10],
        )
        self.assertEqual(observations[0].timestamp_utc, ManualClock().utc_now())
        self.assertEqual(len(rig.dns.calls), 3)
        self.assertEqual(len(rig.doh.calls), 3)

    async def test_slow_external_probes_do_not_delay_gateway_cadence(self) -> None:
        clock = ManualClock()
        starts: asyncio.Queue[float] = asyncio.Queue()
        sleeps: asyncio.Queue[float] = asyncio.Queue()
        wake: asyncio.Queue[None] = asyncio.Queue()
        finish = asyncio.Event()

        async def controlled_sleep(delay: float) -> None:
            sleeps.put_nowait(delay)
            await wake.get()

        class SlowIcmp(Scripted):
            async def ping(self, host: str, timeout_s: float) -> float | None:
                if host == GATEWAY:
                    starts.put_nowait(clock.monotonic())
                    return 2.0
                await finish.wait()
                return None

        class SlowTcp(Scripted):
            async def connect(self, host: str, port: int, timeout_s: float) -> float | None:
                await finish.wait()
                return None

        runner = ProbeRunner(
            ProbeTargets(gateway_ip=GATEWAY),
            ProbeDrivers(SlowIcmp(), SlowTcp(), Scripted(), Scripted()),
            clock,
            config=RunnerConfig(timeouts=ProbeTimeouts(10, 10, 10, 10)),
            sleep=controlled_sleep,
        )
        async with contextlib.aclosing(runner.observations()) as stream:
            pending = asyncio.create_task(anext(stream))
            self.assertEqual(await asyncio.wait_for(starts.get(), 2), 1000.0)
            for expected in (1001.0, 1002.0):
                self.assertEqual(await asyncio.wait_for(sleeps.get(), 2), 1.0)
                clock.advance(1)
                wake.put_nowait(None)
                self.assertEqual(await asyncio.wait_for(starts.get(), 2), expected)
            finish.set()
            first = await asyncio.wait_for(pending, 2)
            self.assertEqual(first.monotonic, 1000.0)
            second = await asyncio.wait_for(anext(stream), 2)
            third = await asyncio.wait_for(anext(stream), 2)
            self.assertEqual([second.monotonic, third.monotonic], [1001.0, 1002.0])

    async def test_observation_carries_probe_results(self) -> None:
        rig = Rig(
            icmp=Scripted(lambda host, _t: {GATEWAY: 1.5, "1.1.1.1": 10.0, "9.9.9.9": 12.0}[host]),
            dns=Scripted(lambda *_: 30.0),
            doh=Scripted(lambda *_: None),
        )
        observation = (await rig.collect(1))[0]
        self.assertEqual(observation.gateway_rtt_ms, 1.5)
        self.assertEqual(observation.primary, ExternalProbe(10.0, 2.0, True))
        self.assertEqual(observation.secondary, ExternalProbe(12.0, 2.0, True))
        self.assertEqual(observation.dns.system_rtt_ms, 30.0)
        self.assertIsNone(observation.dns.doh_rtt_ms)
        self.assertIsNone(observation.wifi)
        self.assertIsNone(observation.arp_ok)

    async def test_dns_probe_names_are_random_per_probe(self) -> None:
        rig = Rig()
        await rig.collect(11)
        names = [call[0] for call in rig.dns.calls]
        self.assertEqual(len(set(names)), 3)
        for name in names:
            self.assertTrue(name.endswith(PROBE_DOMAIN_SUFFIX))
            uuid.UUID(name.removesuffix(PROBE_DOMAIN_SUFFIX))


class RunnerFallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_no_tcp_fallback_while_icmp_succeeds(self) -> None:
        rig = Rig()
        first, observation = await rig.collect(2)
        self.assertTrue(first.primary.tcp_attempted)
        self.assertTrue(first.secondary.tcp_attempted)
        self.assertEqual(
            set(rig.tcp.calls),
            {("1.1.1.1", 443, 1.0), ("8.8.8.8", 443, 1.0)},
        )
        self.assertFalse(observation.primary.tcp_attempted)
        self.assertFalse(observation.secondary.tcp_attempted)

    async def test_tcp_fallback_targets_follow_the_failed_icmp_target(self) -> None:
        rig = Rig(
            icmp=Scripted(lambda host, _t: None if host == "9.9.9.9" else 2.0),
            tcp=Scripted(lambda *_: 31.0),
        )
        _, observation = await rig.collect(2)
        self.assertEqual(
            set(rig.tcp.calls),
            {("1.1.1.1", 443, 1.0), ("8.8.8.8", 443, 1.0)},
        )
        self.assertEqual(observation.primary, ExternalProbe(2.0))
        self.assertEqual(observation.secondary, ExternalProbe(None, 31.0, True))

    async def test_both_icmp_failures_probe_both_fallbacks(self) -> None:
        rig = Rig(
            icmp=Scripted(lambda host, _t: 2.0 if host == GATEWAY else None),
            tcp=Scripted(lambda *_: None),
        )
        observation = (await rig.collect(1))[0]
        self.assertEqual(set(rig.tcp.calls), {("1.1.1.1", 443, 1.0), ("8.8.8.8", 443, 1.0)})
        self.assertTrue(observation.primary.fully_failed)
        self.assertTrue(observation.secondary.fully_failed)

    async def test_gateway_failure_does_not_trigger_tcp_fallback(self) -> None:
        rig = Rig(icmp=Scripted(lambda host, _t: None if host == GATEWAY else 2.0))
        _, observation = await rig.collect(2)
        self.assertIsNone(observation.gateway_rtt_ms)
        self.assertEqual(len(rig.tcp.calls), 2)


class RunnerTimeoutTests(unittest.IsolatedAsyncioTestCase):
    async def test_spec_timeouts_are_passed_to_each_driver(self) -> None:
        rig = Rig(icmp=Scripted(lambda host, _t: 2.0 if host == GATEWAY else None))
        await rig.collect(1)
        timeouts = {call[0]: call[-1] for call in rig.icmp.calls}
        self.assertEqual(timeouts, {GATEWAY: 0.8, "1.1.1.1": 1.0, "9.9.9.9": 1.0})
        self.assertEqual({call[-1] for call in rig.tcp.calls}, {1.0})
        self.assertEqual(rig.dns.calls[0][1], 1.5)
        self.assertEqual(rig.doh.calls, [(1.5,)])

    async def test_driver_failures_become_none_instead_of_raising(self) -> None:
        for name, outcome in {
            "exception": RuntimeError("driver bug"),
            "os error": OSError("unreachable"),
            "negative": -1.0,
            "nan": math.nan,
            "infinite": math.inf,
        }.items():
            with self.subTest(name):
                rig = Rig(
                    icmp=Scripted(lambda *_: outcome),
                    tcp=Scripted(lambda *_: outcome),
                    dns=Scripted(lambda *_: outcome),
                    doh=Scripted(lambda *_: outcome),
                )
                observation = (await rig.collect(1))[0]
                self.assertIsNone(observation.gateway_rtt_ms)
                self.assertTrue(observation.primary.fully_failed)
                self.assertTrue(observation.secondary.fully_failed)
                self.assertIsNone(observation.dns.system_rtt_ms)
                self.assertIsNone(observation.dns.doh_rtt_ms)

    async def test_hung_drivers_are_cut_off_at_their_timeout(self) -> None:
        hung = [Scripted(lambda *_: HANG) for _ in range(4)]
        rig = Rig(
            icmp=hung[0],
            tcp=hung[1],
            dns=hung[2],
            doh=hung[3],
            config=RunnerConfig(timeouts=ProbeTimeouts(0.01, 0.01, 0.01, 0.01)),
        )
        observation = (await rig.collect(1))[0]
        self.assertIsNone(observation.gateway_rtt_ms)
        self.assertTrue(observation.primary.fully_failed)
        self.assertIsNone(observation.dns.system_rtt_ms)
        self.assertIsNone(observation.dns.doh_rtt_ms)
        self.assertTrue(all(driver.cancelled == len(driver.calls) for driver in hung))
        self.assertEqual(other_tasks(), set())


class RunnerCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_mid_tick_propagates_and_cleans_up(self) -> None:
        hung = [Scripted(lambda *_: HANG) for _ in range(4)]
        rig = Rig(icmp=hung[0], tcp=hung[1], dns=hung[2], doh=hung[3])

        async def consume() -> None:
            async for _ in rig.runner.observations():
                self.fail("no observation expected while probes hang")

        task = asyncio.create_task(consume())
        await hung[0].started.wait()
        await hung[2].started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(task.cancelled())
        for driver in hung[0], hung[2], hung[3]:
            self.assertEqual(driver.cancelled, len(driver.calls))
        self.assertEqual(other_tasks(), set())

    async def test_cancel_while_sleeping_propagates(self) -> None:
        rig = Rig()
        runner = ProbeRunner(
            ProbeTargets(gateway_ip=GATEWAY),
            ProbeDrivers(rig.icmp, rig.tcp, rig.dns, rig.doh),
            rig.clock,
        )
        first_seen = asyncio.Event()

        async def consume() -> None:
            async for _ in runner.observations():
                first_seen.set()

        task = asyncio.create_task(consume())
        await first_seen.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(other_tasks(), set())

    async def test_closing_the_stream_leaves_no_tasks(self) -> None:
        rig = Rig()
        await rig.collect(7)
        self.assertEqual(other_tasks(), set())


class RunnerEngineIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_external_outage_opens_exactly_one_isp_outage(self) -> None:
        rig = Rig(
            icmp=Scripted(lambda host, _t: 2.0 if host == GATEWAY else None),
            tcp=Scripted(lambda *_: None),
        )
        engine = DiagnosticEngine()
        opened: list[tuple[int, FaultCode]] = []
        for index, observation in enumerate(await rig.collect(8)):
            opened.extend(
                (index, event.fault_code)
                for event in engine.observe(observation)
                if isinstance(event, FaultOpened)
            )
        self.assertEqual(opened, [(5, FaultCode.ISP_OUTAGE)])
        self.assertEqual(engine.state, SystemState.ACTIVE_FAULT)


class FakeHttpResponse:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def __enter__(self) -> FakeHttpResponse:
        return self

    def __exit__(self, *exc_info: object) -> None:
        return None

    def read(self, limit: int) -> bytes:
        return self._body[:limit]


class TcpDriverTests(unittest.IsolatedAsyncioTestCase):
    async def start_loopback_server(self) -> asyncio.Server:
        async def accept(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            writer.close()

        server = await asyncio.start_server(accept, "127.0.0.1", 0)

        async def close() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(close)
        return server

    async def test_connect_to_loopback_server_returns_rtt(self) -> None:
        server = await self.start_loopback_server()
        port = server.sockets[0].getsockname()[1]
        rtt = await AsyncioTcpConnectDriver().connect("127.0.0.1", port, 2.0)
        self.assertIsNotNone(rtt)
        self.assertGreaterEqual(rtt, 0.0)

    async def test_refused_connection_returns_none(self) -> None:
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            port = unused.getsockname()[1]
        self.assertIsNone(await AsyncioTcpConnectDriver().connect("127.0.0.1", port, 5.0))

    async def test_connect_timeout_returns_none(self) -> None:
        async def never_connects(*_args: object, **_kwargs: object) -> None:
            await asyncio.Event().wait()

        with mock.patch("asyncio.open_connection", new=never_connects):
            self.assertIsNone(await AsyncioTcpConnectDriver().connect("127.0.0.1", 9, 0.01))


class SystemDnsDriverTests(unittest.IsolatedAsyncioTestCase):
    async def resolve_with(self, getaddrinfo: Callable[..., object]) -> float | None:
        with mock.patch.object(asyncio.get_running_loop(), "getaddrinfo", new=getaddrinfo):
            return await AsyncioSystemDnsDriver().resolve(random_probe_name(), 0.05)

    async def test_resolved_name_counts_as_a_working_resolver(self) -> None:
        async def answer(*_args: object, **_kwargs: object) -> list:
            return []

        self.assertIsNotNone(await self.resolve_with(answer))

    async def test_nxdomain_style_error_counts_as_a_working_resolver(self) -> None:
        async def nxdomain(*_args: object, **_kwargs: object) -> list:
            raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")

        rtt = await self.resolve_with(nxdomain)
        self.assertIsNotNone(rtt)
        self.assertGreaterEqual(rtt, 0.0)

    async def test_temporary_failure_and_other_errors_are_failures(self) -> None:
        async def tempfail(*_args: object, **_kwargs: object) -> list:
            raise socket.gaierror(socket.EAI_AGAIN, "Temporary failure")

        async def broken(*_args: object, **_kwargs: object) -> list:
            raise OSError("no route")

        self.assertIsNone(await self.resolve_with(tempfail))
        self.assertIsNone(await self.resolve_with(broken))

    async def test_timeout_is_a_failure(self) -> None:
        async def hang(*_args: object, **_kwargs: object) -> list:
            await asyncio.Event().wait()
            return []

        self.assertIsNone(await self.resolve_with(hang))

    async def test_name_passed_to_the_resolver_is_an_invalid_tld_probe_name(self) -> None:
        seen: list[str] = []

        async def record(name: str, *_args: object, **_kwargs: object) -> list:
            seen.append(name)
            return []

        await self.resolve_with(record)
        self.assertTrue(seen[0].endswith(PROBE_DOMAIN_SUFFIX))


class DohDriverTests(unittest.IsolatedAsyncioTestCase):
    async def query_with(self, urlopen: Callable[..., object]) -> float | None:
        opener = mock.Mock()
        opener.open.side_effect = urlopen
        with mock.patch("urllib.request.build_opener", return_value=opener) as build:
            result = await UrllibDohDriver().query(0.5)
        self.assertEqual(build.call_args.args[0].proxies, {})
        return result

    async def test_noerror_response_returns_rtt_and_uses_https_to_1_1_1_1(self) -> None:
        seen: list[tuple[str, str, float]] = []

        def urlopen(request: object, timeout: float) -> FakeHttpResponse:
            seen.append((request.full_url, request.get_header("Accept"), timeout))
            return FakeHttpResponse(200, json.dumps({"Status": 0}).encode())

        rtt = await self.query_with(urlopen)
        self.assertIsNotNone(rtt)
        self.assertEqual(seen, [(DOH_URL, "application/dns-json", 0.5)])
        self.assertTrue(DOH_URL.startswith("https://1.1.1.1/dns-query"))

    async def test_bad_answers_and_errors_are_failures(self) -> None:
        def raising(exc: BaseException) -> Callable[..., object]:
            def urlopen(*_args: object, **_kwargs: object) -> object:
                raise exc

            return urlopen

        cases = {
            "servfail": lambda *_a, **_k: FakeHttpResponse(200, b'{"Status": 2}'),
            "http error status": lambda *_a, **_k: FakeHttpResponse(503, b'{"Status": 0}'),
            "not json": lambda *_a, **_k: FakeHttpResponse(200, b"<html>"),
            "json not an object": lambda *_a, **_k: FakeHttpResponse(200, b"[0]"),
            "url error": raising(urllib.error.URLError("unreachable")),
            "socket timeout": raising(TimeoutError()),
        }
        for name, urlopen in cases.items():
            with self.subTest(name):
                self.assertIsNone(await self.query_with(urlopen))


if __name__ == "__main__":
    unittest.main()
