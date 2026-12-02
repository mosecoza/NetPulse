import asyncio
import unittest
from unittest import mock

from diag_support import make_observation
from support import ManualClock

from netpulse.diagnostics.live import GATEWAY_CHECK_SECONDS, LiveObservationSource


class FakeRunner:
    def __init__(self, observation):
        self.observation = observation
        self.closed = False

    async def observations(self):
        try:
            yield self.observation
            await asyncio.Event().wait()
        finally:
            self.closed = True


class LiveSourceTests(unittest.IsolatedAsyncioTestCase):
    async def test_changed_route_closes_existing_probes(self):
        clock = ManualClock()
        wake = asyncio.Event()
        sleeping = asyncio.Event()

        async def sleep(delay):
            self.assertEqual(delay, GATEWAY_CHECK_SECONDS)
            sleeping.set()
            await wake.wait()

        runner = FakeRunner(make_observation(clock))
        source = LiveObservationSource(clock, discover=lambda: "192.0.2.2", sleep=sleep)
        stream = source._until_route_changes(runner, "192.0.2.1")
        self.assertEqual(await anext(stream), runner.observation)
        await asyncio.wait_for(sleeping.wait(), 2)
        wake.set()
        with self.assertLogs("netpulse.diagnostics.live", "WARNING") as logs:
            with self.assertRaises(StopAsyncIteration):
                await asyncio.wait_for(anext(stream), 2)
        self.assertTrue(runner.closed)
        self.assertNotIn("192.0.2", " ".join(logs.output))

    async def test_missing_gateway_retries_before_starting_probe_runner(self):
        clock = ManualClock()
        release = asyncio.Event()
        sleeping = asyncio.Event()
        discoveries = iter((None, "192.0.2.1"))

        async def sleep(delay):
            self.assertEqual(delay, GATEWAY_CHECK_SECONDS)
            sleeping.set()
            await release.wait()
            release.clear()

        fake = FakeRunner(make_observation(clock))
        source = LiveObservationSource(
            clock, discover=lambda: next(discoveries), driver_factory=lambda: object(), sleep=sleep
        )
        with mock.patch("netpulse.diagnostics.live.ProbeRunner", return_value=fake) as runner:
            with self.assertLogs("netpulse.diagnostics.live", "WARNING"):
                stream = source.observations()
                pending = asyncio.create_task(anext(stream))
                await asyncio.wait_for(sleeping.wait(), 2)
                runner.assert_not_called()
                release.set()
                self.assertEqual(await asyncio.wait_for(pending, 2), fake.observation)
                await stream.aclose()
        self.assertTrue(fake.closed)
