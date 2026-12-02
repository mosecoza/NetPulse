"""Discover the active gateway and supply live observations to the collector."""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import logging
import subprocess
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable

from netpulse.core.clock import Clock
from netpulse.diagnostics.network import DatagramIcmpDriver, WindowsIcmpDriver, default_gateway
from netpulse.diagnostics.observation import Observation
from netpulse.diagnostics.probers import (
    AsyncioSystemDnsDriver,
    AsyncioTcpConnectDriver,
    IcmpDriver,
    ProbeDrivers,
    ProbeRunner,
    ProbeTargets,
    UrllibDohDriver,
)

logger = logging.getLogger(__name__)
GATEWAY_CHECK_SECONDS = 30.0
RECONFIGURE_PAUSE_SECONDS = 2.0


def _icmp_driver() -> IcmpDriver:
    return WindowsIcmpDriver() if sys.platform == "win32" else DatagramIcmpDriver()


class LiveObservationSource:
    def __init__(
        self,
        clock: Clock,
        *,
        discover: Callable[[], str | None] = default_gateway,
        driver_factory: Callable[[], IcmpDriver] = _icmp_driver,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._clock = clock
        self._discover = discover
        self._driver_factory = driver_factory
        self._sleep = sleep

    async def observations(self) -> AsyncGenerator[Observation, None]:
        while True:
            gateway = await self._find_gateway()
            if gateway is None:
                await self._sleep(GATEWAY_CHECK_SECONDS)
                continue
            try:
                icmp = await asyncio.to_thread(self._driver_factory)
            except OSError:
                logger.warning("unprivileged ICMP unavailable", extra={"event": "icmp_unavailable"})
                await self._sleep(GATEWAY_CHECK_SECONDS)
                continue
            runner = ProbeRunner(
                ProbeTargets(gateway),
                ProbeDrivers(icmp, AsyncioTcpConnectDriver(), AsyncioSystemDnsDriver(), UrllibDohDriver()),
                self._clock,
            )
            async with contextlib.aclosing(self._until_route_changes(runner, gateway)) as stream:
                async for observation in stream:
                    yield observation
            # Reset the FSM's contiguous sample windows before using another route.
            await self._sleep(RECONFIGURE_PAUSE_SECONDS)

    async def _find_gateway(self) -> str | None:
        try:
            gateway = await asyncio.to_thread(self._discover)
            if gateway is not None:
                gateway = str(ipaddress.IPv4Address(gateway))
        except (OSError, ValueError, subprocess.SubprocessError):
            logger.warning("gateway discovery failed", extra={"event": "gateway_unavailable"})
            return None
        if gateway is None:
            logger.warning("no default gateway available", extra={"event": "gateway_unavailable"})
        return gateway

    async def _until_route_changes(
        self, runner: ProbeRunner, gateway: str
    ) -> AsyncGenerator[Observation, None]:
        stream = runner.observations()
        next_tick: asyncio.Task[Observation] | None = None
        check = asyncio.ensure_future(self._sleep(GATEWAY_CHECK_SECONDS))
        try:
            while True:
                if next_tick is None:
                    next_tick = asyncio.create_task(anext(stream))
                done, _ = await asyncio.wait((next_tick, check), return_when=asyncio.FIRST_COMPLETED)
                if check in done:
                    if await self._find_gateway() != gateway:
                        logger.warning("network route changed", extra={"event": "gateway_changed"})
                        return
                    check = asyncio.ensure_future(self._sleep(GATEWAY_CHECK_SECONDS))
                if next_tick in done:
                    observation = next_tick.result()
                    next_tick = None
                    yield observation
        finally:
            check.cancel()
            if next_tick is not None:
                next_tick.cancel()
            await asyncio.gather(check, *([next_tick] if next_tick else []), return_exceptions=True)
            await stream.aclose()
